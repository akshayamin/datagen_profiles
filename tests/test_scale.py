"""Large-table safeguards: histogram skew, ANSI-safe parsing, row / key-hash sampling, resume, embedded lookups."""

import random

import local_source as ls
import pytest
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from synth import generate, pipeline, profiler, relationships, sqlparse_util

SCHEMA = "scale_test"


@pytest.fixture(scope="module")
def schema(spark):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA}")
    return SCHEMA


def _fanout_window(counts_df, n_values):
    """The previous implementation (global sort + single-partition window), kept as the reference."""
    agg = counts_df.agg(F.sum("n").alias("t"), F.max("n").alias("m"), F.count(F.lit(1)).alias("d")).first()
    total, used = agg["t"] or 0, agg["d"] or 0
    n_values = max(n_values, used)
    k = max(1, -(-n_values // 10))
    top10 = counts_df.orderBy(F.desc("n")).limit(k).agg(F.sum("n")).first()[0]
    zeros = n_values - used
    s = counts_df.withColumn("r", F.row_number().over(Window.orderBy("n")) + F.lit(zeros)) \
        .agg(F.sum(F.col("r") * F.col("n"))).first()[0]
    gini = (2 * s) / (n_values * total) - (n_values + 1) / n_values
    return {"top1": round(agg["m"] / total, 6), "top10pct": round(top10 / total, 6), "gini": round(gini, 6),
            "coverage": round(used / n_values, 6), "mean": round(total / max(used, 1), 4)}


@pytest.mark.parametrize("extra_values", [0, 500], ids=["all_used", "with_zeros"])
def test_fanout_histogram_matches_the_window_version(spark, extra_values):
    rng = random.Random(3)
    counts = [max(1, int(rng.paretovariate(1.3))) for _ in range(5000)]  # heavy-tailed rows per key
    df = spark.createDataFrame([(c,) for c in counts], "n long")
    n_values = len(counts) + extra_values
    assert profiler.fanout(df, n_values) == pytest.approx(_fanout_window(df, n_values), abs=1e-6)


def test_bad_values_in_string_dates_and_numbers_do_not_fail_under_ansi(spark, schema):
    spark.conf.set("spark.sql.ansi.enabled", "true")
    rows = [(f"2022{1 + i % 12:02d}{1 + i % 28:02d}", f"{i * 1.37:.2f}", f"{i % 24:02d}{i % 60:02d}00")
            for i in range(1000)]
    rows[:3] = [("00000000", "N/A", "246000"), ("20220231", "", "2460xx"), ("20221131", "1.5", "000000")]
    spark.createDataFrame(rows, "dt string, amt string, txn_tm string") \
        .write.mode("overwrite").saveAsTable(f"{schema}.dirty")
    with pytest.raises(Exception):  # what the profiler used to run: ANSI fails the whole query on one bad value
        spark.sql(f"SELECT max(unix_date(to_date(dt, 'yyyyMMdd'))) FROM {schema}.dirty").collect()

    p = profiler.profile_table(spark, f"{schema}.dirty", casts={"amt": {"DOUBLE"}})
    dt, amt = p.column("dt"), p.column("amt")
    assert dt.kind == "date" and amt.kind == "number"
    # bad values are left out: valid days run 2022-01-01 .. 2022-12-28 (unix days 18993 .. 19354)
    assert (dt.encoded["min"], dt.encoded["max"]) == (18993, 19354) and len(dt.day_weights) < 400
    assert amt.quantiles[-1][1] == pytest.approx(999 * 1.37, rel=1e-6) and p.column("txn_tm").kind == "time"


@pytest.fixture(scope="module")
def skewed(spark, schema):
    """A 200k-row fact with skewed card ids, weighted codes, amounts and dates; a 50k-row merchant table."""
    spark.range(200_000).select(
        F.floor(F.pow(F.rand(11), 3) * 20_000).cast("bigint").alias("card_id"),
        (F.col("id") % 60_000).cast("bigint").alias("merchant_id"),
        F.element_at(F.array(*[F.lit(c) for c in "AABBBCDDDDEFGH"]),
                     (F.floor(F.rand(12) * 14) + 1).cast("int")).alias("code"),
        F.round(F.exp(F.randn(13)) * 40, 2).alias("amount"),
        F.date_add(F.lit("2022-01-01").cast("date"), F.floor(F.rand(14) * 90).cast("int")).alias("txn_dt"),
    ).write.mode("overwrite").saveAsTable(f"{schema}.txn")
    spark.range(50_000).select(F.col("id").alias("merchant_id"), (F.col("id") % 7).alias("seg")) \
        .write.mode("overwrite").saveAsTable(f"{schema}.merchant")
    return f"{schema}.txn", f"{schema}.merchant"


def _profiles(spark, skewed, sample_rows, key_sample_rows):
    txn, merchant = skewed
    crit = {"card_id": {"group", "join"}, "merchant_id": {"join"}, "code": {"group"}}
    return (profiler.profile_table(spark, txn, critical=crit, sample_rows=sample_rows, key_sample_rows=key_sample_rows),
            profiler.profile_table(spark, merchant, critical={"merchant_id": {"join"}}, sample_rows=sample_rows,
                                   key_sample_rows=key_sample_rows))


def test_sampled_profile_agrees_with_the_full_profile(spark, skewed):
    (full, _), (smp, _) = _profiles(spark, skewed, 0, 0), _profiles(spark, skewed, 20_000, 40_000)
    assert not full.sampled and full.key_fraction == 1.0
    assert smp.sampled and smp.row_fraction == pytest.approx(0.1) and smp.key_fraction == pytest.approx(0.2)
    for name in ("amount", "txn_dt", "card_id"):  # exact: from the full-table pass
        f, s = full.column(name), smp.column(name)
        assert (f.min, f.max, f.null_fraction, f.distinct) == (s.min, s.max, s.null_fraction, s.distinct)
    fa, sa = full.column("amount"), smp.column("amount")
    assert sa.quantiles[0] == fa.quantiles[0] and sa.quantiles[-1] == fa.quantiles[-1]  # exact ends
    spread = fa.quantiles[-1][1] - fa.quantiles[0][1]
    for (p, x), (_, y) in zip(fa.quantiles, sa.quantiles):
        if 0.05 <= p <= 0.95:
            assert abs(x - y) <= 0.01 * spread, p
    share = {v: n / full.rows for v, n in full.column("code").top_values}
    for v, n in smp.column("code").top_values:
        assert abs(n / smp.rows - share[v]) < 0.01, v
    days_f, days_s = dict(full.column("txn_dt").day_weights), dict(smp.column("txn_dt").day_weights)
    assert set(days_f) == set(days_s)
    fo, so = full.column("card_id").fanout, smp.column("card_id").fanout
    for k in ("gini", "top10pct", "coverage"):
        assert abs(fo[k] - so[k]) < 0.03, k
    assert so["mean"] == pytest.approx(fo["mean"], rel=0.1)


def test_key_hash_sampled_links_agree_with_full_links(spark, skewed):
    for sample in (0, 40_000):
        txn, merchant = _profiles(spark, skewed, sample, sample)
        s = relationships.measure_link(spark, txn, txn.column("merchant_id"), merchant, merchant.column("merchant_id"))
        if not sample:
            full = s
            continue
        assert s["key_fraction"] == pytest.approx(0.2)
        assert abs(s["a_in_b"] - full["a_in_b"]) < 0.02 and s["b_in_a"] == full["b_in_a"] == 1.0
        assert s["b_unique"] and not s["a_unique"] and full["b_unique"] and not full["a_unique"]
        for k in ("distinct_a", "distinct_b", "distinct_both", "rows_a"):
            assert s[k] == pytest.approx(full[k], rel=0.1), k
        assert abs(s["fanout_a"]["gini"] - full["fanout_a"]["gini"]) < 0.03
        assert relationships._is_unique_exact(spark, merchant, "merchant_id")
        assert not relationships._is_unique_exact(spark, txn, "card_id")


def test_resume_reuses_a_profile_only_when_it_was_made_the_same_way(spark, source, columns, sql_text, tmp_path,
                                                                    monkeypatch):
    facts = sqlparse_util.analyze_queries(sql_text, columns)
    config, fqn = str(tmp_path / "demo_3x_config.yaml"), f"{ls.CATALOG}.{ls.SCHEMA}.demo_dim_merchant"
    first, loaded = pipeline.profile_or_load(spark, fqn, facts, 100, config)
    assert not loaded and first.fingerprint
    real = profiler.profile_table
    monkeypatch.setattr(profiler, "profile_table", lambda *a, **k: pytest.fail("should have been loaded"))
    again, loaded = pipeline.profile_or_load(spark, fqn, facts, 100, config)
    assert loaded and again.to_dict() == first.to_dict()
    monkeypatch.setattr(profiler, "profile_table", real)
    _, loaded = pipeline.profile_or_load(spark, fqn, facts, 50, config)  # other settings: profiled again
    assert not loaded
    _, loaded = pipeline.profile_or_load(spark, fqn, facts, 50, config, resume=False)
    assert not loaded


def test_copied_lookup_is_recreated_from_the_config_without_the_source(spark, schema, tmp_path):
    src, tgt = f"{schema}.lookup_src", f"{schema}.lookup_tgt"
    spark.sql(f"DROP TABLE IF EXISTS {src}")
    spark.sql(f"CREATE TABLE {src} (code string, descr string, rate decimal(5,2), since date, n int) USING parquet")
    spark.sql(f"INSERT INTO {src} VALUES ('05', 'purchase', 1.25, DATE'2020-02-29', 7), "
              f"('06', NULL, NULL, NULL, NULL), ('25', 'it''s a refund', -0.50, DATE'1999-12-31', -3)")
    expected = sorted(map(tuple, spark.table(src).collect()), key=str)
    pt = {"name": "lookup", "source": src, "target": tgt, "rows": 3, "source_rows": 3, "copy": True, "comment": None,
          "columns": [{"name": f.name, "type": f.dataType.simpleString(), "nullable": True, "comment": None}
                      for f in spark.table(src).schema.fields],
          "partition_columns": [], "clustering_columns": [], "drop": [], "primary_key": [], "foreign_keys": []}
    cfg = {"post": {"tables": [pt]}}
    pipeline.embed_copied_rows(spark, cfg, log=lambda m: None)
    path = str(tmp_path / "cfg.yaml")
    generate.save_config(cfg, path)
    spark.sql(f"DROP TABLE {src}")  # what 02 sees outside the customer's workspace
    assert generate.write_table(spark, generate.load_config(path), "lookup", table_format="parquet",
                                log=lambda m: None) == 3
    assert sorted(map(tuple, spark.table(tgt).collect()), key=str) == expected


def test_unique_columns_are_confirmed_exactly_despite_the_approximate_count(spark, schema):
    # the 5% sketch counts 500k unique ids as ~470k (ratio 0.94, below the 0.95 'unique' cut-off)
    spark.range(500_000).select(F.col("id").alias("txn_id"), F.col("id").cast("string").alias("ref"),
                                F.when(F.col("id") % 100 == 0, F.lit(-1)).otherwise(F.col("id")).alias("almost")) \
        .write.mode("overwrite").saveAsTable(f"{schema}.uniq")
    for sizes in ((0, 0), (100_000, 50_000)):  # full table; a "large" table checked on its row and key samples
        p = profiler.profile_table(spark, f"{schema}.uniq", sample_rows=sizes[0], key_sample_rows=sizes[1])
        for name in ("txn_id", "ref"):
            assert (p.column(name).distinct, p.column(name).unique_ratio) == (500_000, 1.0), (name, sizes)
        assert p.column("almost").unique_ratio < 1.0  # 1% of rows share one value: not unique


def test_unused_and_unreadable_tables_in_the_schema_dont_stop_planning(spark, tmp_path, capsys):
    s = "plan_test"
    spark.sql(f"DROP DATABASE IF EXISTS {s} CASCADE")
    spark.sql(f"CREATE DATABASE {s}")
    for t in ("used_a", "used_b", "unused", "gone"):
        spark.range(10).select(F.col("id").alias("k"), (F.col("id") % 3).alias("v")).write.saveAsTable(f"{s}.{t}")
    spark.sql(f"CREATE VIEW {s}.broken_unused AS SELECT * FROM {s}.gone")
    spark.sql(f"CREATE VIEW {s}.broken_used AS SELECT * FROM {s}.gone")
    spark.sql(f"DROP TABLE {s}.gone")  # both views now fail to resolve
    sql = tmp_path / "q.sql"
    sql.write_text("SELECT a.k, b.v FROM used_a a JOIN used_b b ON a.k = b.k WHERE b.v = 1;\n"
                   "SELECT count(*) FROM broken_used;\nSELECT * FROM other_schema.elsewhere;\n")
    logs = []
    tables, facts = pipeline.plan_tables(spark, "spark_catalog", s, "@queries", str(sql), "demo_3x_", log=logs.append)
    assert sorted(pipeline.short_name(t) for t in tables) == ["used_a", "used_b"]
    out = capsys.readouterr().out
    assert "skipped spark_catalog.plan_test.broken_used, which can't be read" in out
    assert "broken_unused" not in out and "unused" not in " ".join(logs[1:])  # never even looked at
    assert "not profiled: broken_used, other_schema.elsewhere" in out and "fully-qualified" in out
    assert any("5 tables in spark_catalog.plan_test; 3 named in the SQL" in m for m in logs)


def test_row_scaling_never_overflows_a_long(spark):
    """A 90B-row table spread over 139M values: i * 139M overflows a long, so the scale and mulmod helpers switch to
    double / decimal there, and keep plain long math (unchanged expressions) where the product fits."""
    from synth.derive import _mulmod, _scaled
    n, k = 90_000_000_000, 139_028_633
    assert _scaled("floor", "x", 3_150_000_000, 365_731_036, 3_150_000_000) == "floor(x * 365731036 / 3150000000)"
    assert "double" in _scaled("floor", "x", n, k, n)
    assert "decimal" in _mulmod("x", n, 2_654_435_761, 36_000_000_001)
    rows = spark.sql(f"""SELECT {_scaled('floor', 'x', n, k, n)} AS g,
                                {_mulmod('x', n, 2_654_435_761, 36_000_000_001, plus='7')} AS m
                         FROM VALUES (0L), ({n - 1}L), ({n // 2}L) AS t(x)""").collect()
    xs = [0, n - 1, n // 2]
    assert [r.g for r in rows] == [x * k // n for x in xs]
    assert [r.m for r in rows] == [(x * 2_654_435_761 + 7) % 36_000_000_001 for x in xs]
