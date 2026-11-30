"""Re-deriving a returned config, zero-overlap joins, quoting, target guard, Iceberg DDL, profiles fallback."""

import json
import os

import local_source as ls
import pytest
from dbldatagen.core import DataGenPlan, generate as dg_generate
from dbldatagen.core.engine.planner import _extract_column_references
from pyspark.sql import functions as F
from synth import derive, generate, pipeline, sqlparse_util, validate


@pytest.mark.parametrize("value", ["it's", "'", "MCDONALD'S", "a\\b'c", 'say "hi"', "back`tick", "plain"])
def test_string_literals_survive_spark_and_the_plan_check(spark, value):
    lit = derive.sql_str(value)
    assert spark.sql(f"SELECT {lit} AS v").first()["v"] == value
    assert _extract_column_references(f"concat({lit}, {derive.sql_str('ABCDEFGHIJKLMNOPQRSTUVWXYZ')})") == set()


def test_targets_that_are_source_tables_are_refused():
    cfg = {"post": {"tables": [{"name": "t", "source": "cat.s.t", "target": "cat.s.t"}]}}
    with pytest.raises(AssertionError, match="are source tables"):
        generate.check_targets_differ(cfg)
    generate.check_targets_differ({"post": {"tables": [{"name": "t", "source": "cat.s.t", "target": "cat.x.t"}]}})


def test_iceberg_ddl_carries_clustering_and_properties():
    pt = {"target": "aa.b.t", "columns": [{"name": "k", "type": "bigint", "nullable": False, "comment": None},
                                          {"name": "d", "type": "string", "nullable": True, "comment": "it's a day"}],
          "primary_key": [], "partition_columns": [], "clustering_columns": ["d", "k"], "comment": None,
          "properties": {"write.parquet.compression-codec": "zstd"}}
    ddl = generate.table_ddl(pt, "iceberg", if_not_exists=True)
    assert ddl.startswith("CREATE TABLE IF NOT EXISTS aa.b.t (") and "USING ICEBERG" in ddl
    assert "CLUSTER BY (`d`, `k`)" in ddl and "TBLPROPERTIES ('write.parquet.compression-codec' = 'zstd')" in ddl
    assert "`k` bigint NOT NULL" in ddl
    assert "CLUSTER BY" not in generate.table_ddl(pt, "parquet")  # no liquid clustering outside Delta / Iceberg


def test_profiles_are_found_next_to_the_config_when_the_recorded_path_is_elsewhere(tmp_path):
    cfg_path = str(tmp_path / "x_config.yaml")
    assert validate.profiles_file({"profiles_path": "/Workspace/Users/someone/elsewhere.json"}, cfg_path) == \
        str(tmp_path / "x_config_profiles.json")
    here = tmp_path / "p.json"
    here.write_text("{}")
    assert validate.profiles_file({"profiles_path": str(here)}, cfg_path) == str(here)


@pytest.fixture(scope="module")
def star_config(spark, source, tmp_path_factory):
    """The 3-table stand-in profiled and derived (3x), as a customer would return it."""
    d = tmp_path_factory.mktemp("returned")
    path = str(d / "demo_3x_config.yaml")
    tables, facts = pipeline.plan_tables(spark, ls.CATALOG, ls.SCHEMA, "demo_*", ls.QUERIES, "demo_3x_", log=lambda m: None)
    profiles = {pipeline.short_name(t): pipeline.profile_source(spark, t, facts, 100) for t in tables}
    settings = dict(scale=3.0, date_mode="extend", top_n=100, seed=7, source_prefix="demo_", target_prefix="demo_3x_",
                    target_catalog=ls.CATALOG, target_schema="demo_tgt", copy_max_rows=1000, grow_ids=True)
    pipeline.derive_all(spark, tables, profiles, facts, settings, False, path, log=lambda m: None)
    return path


def test_rederive_reproduces_the_config_and_rescales_it(spark, star_config, tmp_path):
    original = generate.load_config(star_config)
    same = pipeline.rederive(spark, star_config, pipeline.profiles_path(star_config), str(tmp_path / "same.yaml"),
                             log=lambda m: None)
    for key in ("plan", "domains", "provenance", "relationships", "queries", "warnings"):
        assert same[key] == original[key], key

    layout = {"demo_fact_card_txn": {"clustering_columns": ["txn_dt"], "properties": {"write.parquet.compression-codec": "zstd"}}}
    one = pipeline.rederive(spark, star_config, pipeline.profiles_path(star_config), str(tmp_path / "one.yaml"),
                            {"scale": 1.0, "target_schema": "bench", "target_prefix": "", "source_prefix": ""}, layout,
                            log=lambda m: None)
    for pt in one["post"]["tables"]:
        assert pt["rows"] == pt["source_rows"] and pt["target"] == f"{ls.CATALOG}.bench.{pt['source'].split('.')[-1]}"
    fact = next(pt for pt in one["post"]["tables"] if pt["source"].endswith("demo_fact_card_txn"))
    assert fact["clustering_columns"] == ["txn_dt"] and fact["properties"]
    assert os.path.exists(one["profiles_path"]) and one["derived_from"]["overrides"]["scale"] == 1.0
    assert generate.check_config(one) == []


def test_a_join_that_never_matches_keeps_each_sides_own_values(spark, tmp_path):
    s = "apart_test"
    spark.sql(f"DROP DATABASE IF EXISTS {s} CASCADE")
    spark.sql(f"CREATE DATABASE {s}")
    # a small table keyed by 2-digit text ids, and a fact whose 10-character ids never match them
    spark.range(76).select((F.col("id") + 10).cast("string").alias("vox_id"), F.col("id").alias("seg")) \
        .write.saveAsTable(f"{s}.merchants")
    # ids repeat (about 2.5 rows each), so the unique 2-digit side is the domain anchor, as in the customer's data
    spark.range(50_000).select(F.substring(F.sha2((F.col("id") % 20_000).cast("string"), 256), 1, 10).alias("vmid"),
                               (F.col("id") % 7).alias("amt")).write.saveAsTable(f"{s}.facts")
    sql = tmp_path / "q.sql"
    sql.write_text("SELECT f.vmid, m.seg FROM facts f JOIN merchants m ON f.vmid = m.vox_id;\n")
    tables, facts = pipeline.plan_tables(spark, "spark_catalog", s, "@queries", str(sql), "x_", log=lambda m: None)
    profiles = {pipeline.short_name(t): pipeline.profile_source(spark, t, facts, 100) for t in tables}
    settings = dict(scale=1.0, date_mode="extend", top_n=100, seed=1, source_prefix="", target_prefix="x_",
                    target_catalog="spark_catalog", target_schema=s, copy_max_rows=0, grow_ids=True)
    cfg, rel = pipeline.derive_all(spark, tables, profiles, facts, settings, False, str(tmp_path / "c.yaml"),
                                   log=lambda m: None)
    assert [d["anchor"]["column"] for d in rel.domains] == ["vox_id"]  # the join is measured, anchored on the ids...
    prov = cfg["provenance"]["x_facts"]["vmid"]
    assert not prov["rule"].startswith("key domain") and "no values are shared" in prov["note"]  # ...but not shared
    assert not any("some values will repeat" in w for w in cfg["warnings"])
    df = dg_generate(spark, DataGenPlan.model_validate(cfg["plan"]))["x_facts"]
    got = df.agg(F.countDistinct("vmid").alias("d"), F.min(F.length("vmid")).alias("lo")).first()
    assert got["d"] > 15_000 and got["lo"] == 10  # its own cardinality and format, not the 2-digit ids


def test_rederive_tool_writes_layout_and_ddl(spark, star_config, tmp_path):
    import importlib.util

    spec = importlib.util.spec_from_file_location("rederive_tool", os.path.join(ls.ROOT, "tools", "rederive.py"))
    tool = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tool)
    details = tmp_path / "details.csv"
    details.write_text("table_name,clusteringColumns,partitionColumns,properties\n"
                       'demo_fact_card_txn,"[""txn_dt""]",[],"{""write.parquet.compression-codec"": ""zstd"", '
                       '""write.data.path"": ""s3://x""}"\n')
    layout = tool.layout_from_details(str(details))
    assert layout["demo_fact_card_txn"] == {"clustering_columns": ["txn_dt"], "partition_columns": [],
                                            "properties": {}, "size_bytes": None}  # no write properties
    hier = tmp_path / "hier.csv"  # a hierarchical clustering key becomes PARTITIONED BY, not a property
    hier.write_text("table_name,clusteringColumns,partitionColumns,properties\n"
                    'p,"[""yyyy_mm_dd""]",[],"{""iceberg.liquid.hierarchicalClusteringColumns"": ""yyyy_mm_dd"", '
                    '""iceberg.enableDeletionVectors"": ""false"", ""iceberg.enableRowTracking"": ""false""}"\n')
    assert tool.layout_from_details(str(hier))["p"] == {  # clustering on managed Iceberg needs DVs + row tracking off
        "clustering_columns": [], "partition_columns": ["yyyy_mm_dd"], "size_bytes": None,
        "properties": {"iceberg.enableDeletionVectors": "false", "iceberg.enableRowTracking": "false"}}
    cfg = pipeline.rederive(spark, star_config, pipeline.profiles_path(star_config), str(tmp_path / "o.yaml"),
                            {"scale": 1.0, "target_schema": "bench", "target_prefix": "", "source_prefix": ""}, layout,
                            log=lambda m: None)
    ddl = tool.ddl_script(cfg, "iceberg")
    assert ddl.count("CREATE TABLE IF NOT EXISTS") == 3 and "CREATE SCHEMA IF NOT EXISTS spark_catalog.bench;" in ddl
    assert "CLUSTER BY (`txn_dt`)" in ddl and "TBLPROPERTIES" not in ddl


def test_validation_covers_the_tables_generated_so_far(spark, star_config, tmp_path):
    cfg = pipeline.rederive(spark, star_config, pipeline.profiles_path(star_config), str(tmp_path / "b.yaml"),
                            {"scale": 1.0, "target_schema": "batch_tgt", "target_prefix": "", "source_prefix": ""},
                            log=lambda m: None)
    spark.sql("DROP DATABASE IF EXISTS batch_tgt CASCADE")
    spark.sql("CREATE DATABASE batch_tgt")
    names = [pt["name"] for pt in cfg["post"]["tables"]]
    generate.generate_tables(spark, cfg, table_format="parquet", add_constraints=False, log=lambda *_: None,
                             only=names[:2])  # one batch: two of the three tables
    checks, _ = validate.validate(spark, cfg, validate.load_profiles(cfg["profiles_path"]))
    assert {c["table"] for c in checks} == set(names[:2])
    assert not [c for c in checks if c["status"] == "FAIL" and c["check"] == "row count"]


def test_integer_yyyymmdd_columns_are_generated_as_real_dates(spark, tmp_path):
    s = "intdate_test"
    spark.sql(f"DROP DATABASE IF EXISTS {s} CASCADE")
    spark.sql(f"CREATE DATABASE {s}")
    # 600 days stored as int yyyyMMdd (e.g. a partition column), uneven rows per day
    spark.range(30_000).select(
        F.date_format(F.date_add(F.lit("2021-01-01").cast("date"), (F.pow(F.rand(5), 2) * 600).cast("int")),
                      "yyyyMMdd").cast("int").alias("yyyy_mm_dd"), (F.col("id") % 9).alias("v")) \
        .write.saveAsTable(f"{s}.events")
    sql = tmp_path / "q.sql"
    sql.write_text("SELECT v, count(*) FROM events WHERE yyyy_mm_dd = 20210105 GROUP BY v;\n")
    tables, facts = pipeline.plan_tables(spark, "spark_catalog", s, "@queries", str(sql), "x_", log=lambda m: None)
    profiles = {pipeline.short_name(t): pipeline.profile_source(spark, t, facts, 100) for t in tables}
    settings = dict(scale=1.0, date_mode="extend", top_n=100, seed=3, source_prefix="", target_prefix="x_",
                    target_catalog="spark_catalog", target_schema=s, copy_max_rows=0, grow_ids=True)
    cfg, _ = pipeline.derive_all(spark, tables, profiles, facts, settings, False, str(tmp_path / "c.yaml"),
                                 log=lambda m: None)
    assert cfg["provenance"]["x_events"]["yyyy_mm_dd"]["rule"].startswith("date:")
    df = dg_generate(spark, DataGenPlan.model_validate(cfg["plan"]))["x_events"]
    got = df.select(F.col("yyyy_mm_dd").cast("int").alias("d")).agg(
        F.min("d").alias("lo"), F.max("d").alias("hi"), F.countDistinct("d").alias("n"),
        F.sum(F.when(F.to_date(F.col("d").cast("string"), "yyyyMMdd").isNull(), 1).otherwise(0)).alias("bad")).first()
    assert got["bad"] == 0 and 20210101 <= got["lo"] and got["hi"] <= 20220824 and got["n"] <= 600


def test_writes_replace_rows_check_counts_and_honour_write_partitions(spark, star_config, tmp_path):
    cfg = pipeline.rederive(spark, star_config, pipeline.profiles_path(star_config), str(tmp_path / "w.yaml"),
                            {"scale": 1.0, "target_schema": "write_tgt", "target_prefix": "", "source_prefix": ""},
                            log=lambda m: None)
    spark.sql("DROP DATABASE IF EXISTS write_tgt CASCADE")
    spark.sql("CREATE DATABASE write_tgt")
    pt = next(p for p in cfg["post"]["tables"] if p["source"].endswith("demo_dim_merchant"))
    pt["write_partitions"] = 1  # local Spark has 2 cores: the cap (coalesce) is what applies everywhere
    for _ in range(2):  # a rerun replaces the rows instead of appending
        assert generate.write_table(spark, cfg, pt["name"], table_format="parquet", log=lambda m: None) == pt["rows"]
    loc = spark.sql(f"DESCRIBE TABLE EXTENDED {pt['target']}").where("col_name = 'Location'").first()["data_type"]
    files = [f for f in os.listdir(loc.replace("file:", "")) if f.startswith("part-")]
    assert len(files) == 1
    assert generate.write_partitions(None, 57, 22) == 1
    assert generate.write_partitions(3 * 1024 ** 4, 13_650_000_000, 120) == 6144  # by size
    assert generate.write_partitions(100 * 1024 ** 3, 3_150_000_000, 400) == 1260  # by work (wide table)


def test_domain_keys_fit_the_narrowest_column_type(spark, tmp_path):
    # a small unique anchor spread over a wide DECIMAL(6,0) range, joined by a column with many more ids of its own:
    # the key spacing must leave room for all of them, or the values overflow the type at write time
    s = "keyroom_test"
    spark.sql(f"DROP DATABASE IF EXISTS {s} CASCADE")
    spark.sql(f"CREATE DATABASE {s}")
    spark.range(50).select((F.col("id") * 18_000 + 100_000).cast("decimal(6,0)").alias("gid")) \
        .write.saveAsTable(f"{s}.anchor")
    spark.range(60_000).select(F.when(F.col("id") % 50 == 0, (F.col("id") % 2_500 / 50 * 18_000 + 100_000))
                               .otherwise(F.col("id") % 20_000 + 1).cast("decimal(6,0)").alias("gid")) \
        .write.saveAsTable(f"{s}.member")
    sql = tmp_path / "q.sql"
    sql.write_text("SELECT count(*) FROM member m JOIN anchor a ON m.gid = a.gid;\n")
    tables, facts = pipeline.plan_tables(spark, "spark_catalog", s, "@queries", str(sql), "x_", log=lambda m: None)
    profiles = {pipeline.short_name(t): pipeline.profile_source(spark, t, facts, 100) for t in tables}
    settings = dict(scale=1.0, date_mode="extend", top_n=100, seed=2, source_prefix="", target_prefix="x_",
                    target_catalog="spark_catalog", target_schema=s, copy_max_rows=0, grow_ids=True)
    cfg, rel = pipeline.derive_all(spark, tables, profiles, facts, settings, False, str(tmp_path / "c.yaml"),
                                   log=lambda m: None)
    assert [d["anchor"]["table"] for d in rel.domains] == ["anchor"]
    assert cfg["provenance"]["x_member"]["gid"]["rule"].startswith("key domain")
    spark.conf.set("spark.sql.ansi.enabled", "true")  # an overflow fails the write, as on Databricks
    for t in ("x_anchor", "x_member"):
        got = dg_generate(spark, DataGenPlan.model_validate(cfg["plan"]))[t] \
            .select(F.col("gid").cast("decimal(6,0)").alias("g")).agg(F.max("g").alias("hi"), F.count("g").alias("n")).first()
        assert got["hi"] <= 999_999 and got["n"] > 0, t


def test_columns_derived_from_each_other_keep_one_generated():
    rules = [{"table": "m", "column": "loaddate", "source": "extractdate", "rule": "{day}"},
             {"table": "m", "column": "extractdate", "source": "loaddate", "rule": "{day}"},
             {"table": "t", "column": "a", "source": "b", "rule": "{day}"},
             {"table": "t", "column": "b", "source": "c", "rule": "{day}"}]
    kept = derive.usable_derived_columns(rules)
    assert set(kept) == {("m", "loaddate"), ("t", "a")}  # extractdate and b are generated; the rest follow them


def test_rare_weighted_values_are_drawn_at_their_real_frequency(spark):
    # one value at 5e-5 of rows: below core's 1e-4 WeightedValues resolution (it came out as 0, or as 0.01%)
    from dbldatagen.core import ColumnSpec, TableSpec
    from dbldatagen.core.spec.schema import ExpressionColumn
    b = derive.TableBuild("t", 400_000)
    pick = b.weighted_pick("__v", ["common", "rare"], [1 - 5e-5, 5e-5])
    b.exprs.append(ColumnSpec(name="v", gen=ExpressionColumn(expr=pick)))
    lit = b.literal_bucket("__lit", {"7": 2.5e-5, "-1": 1 - 2.5e-5})
    b.exprs.append(ColumnSpec(name="lit", gen=ExpressionColumn(expr=lit)))
    df = dg_generate(spark, DataGenPlan(seed=4, tables=[TableSpec(name="t", rows=400_000, columns=b.columns())]))["t"]
    got = df.agg(F.sum(F.when(F.col("v") == "rare", 1).otherwise(0)).alias("rare"),
                 F.sum(F.when(F.col("lit") == 7, 1).otherwise(0)).alias("lit")).first()
    assert 5 <= got["rare"] <= 45 and 2 <= got["lit"] <= 25, got  # expected ~20 and ~10


def test_a_repeating_group_by_number_keeps_its_distinct_count(spark, tmp_path):
    s = "discrete_test"
    spark.sql(f"DROP DATABASE IF EXISTS {s} CASCADE")
    spark.sql(f"CREATE DATABASE {s}")
    # 2,000 distinct ids spread over [10, 9,999,990], ~50 rows each, grouped on by the SQL
    spark.range(100_000).select(((F.col("id") % 2_000) * 4_999 + 10).cast("int").alias("acquirer_bid"),
                                (F.rand(9) * 100).alias("amt")).write.saveAsTable(f"{s}.auths")
    sql = tmp_path / "q.sql"
    sql.write_text("SELECT acquirer_bid, sum(amt) FROM auths GROUP BY acquirer_bid;\n")
    tables, facts = pipeline.plan_tables(spark, "spark_catalog", s, "@queries", str(sql), "x_", log=lambda m: None)
    profiles = {pipeline.short_name(t): pipeline.profile_source(spark, t, facts, 100) for t in tables}
    settings = dict(scale=1.0, date_mode="extend", top_n=100, seed=5, source_prefix="", target_prefix="x_",
                    target_catalog="spark_catalog", target_schema=s, copy_max_rows=0, grow_ids=True)
    cfg, _ = pipeline.derive_all(spark, tables, profiles, facts, settings, False, str(tmp_path / "c.yaml"),
                                 log=lambda m: None)
    assert cfg["provenance"]["x_auths"]["acquirer_bid"]["rule"].startswith("number: discrete")
    got = dg_generate(spark, DataGenPlan.model_validate(cfg["plan"]))["x_auths"].agg(
        F.countDistinct("acquirer_bid").alias("n"), F.min("acquirer_bid").alias("lo"), F.max("acquirer_bid").alias("hi")).first()
    assert 1_700 <= got["n"] <= 2_100 and got["lo"] >= 10 and got["hi"] <= 9_999_990, got  # not ~100k distinct


def test_small_tables_reproduce_value_counts_exactly(spark):
    # 57 rows, 9 values with source counts 38,8,3,2,2,1,1,1,1: every value appears, with its count to within one row
    from dbldatagen.core import ColumnSpec, TableSpec
    from dbldatagen.core.spec.schema import ExpressionColumn
    counts = [38, 8, 3, 2, 2, 1, 1, 1, 1]
    values = [f"v{i}" for i in range(9)]
    b = derive.TableBuild("small", 57)
    b.exprs.append(ColumnSpec(name="v", gen=ExpressionColumn(expr=b.weighted_pick("__v", values, counts))))
    got = dict(dg_generate(spark, DataGenPlan(seed=11, tables=[TableSpec(name="small", rows=57, columns=b.columns())]))["small"]
               .groupBy("v").count().collect())
    assert set(got) == set(values) and all(abs(got[v] - c) <= 1 for v, c in zip(values, counts)), got


def test_validation_passes_all_null_columns_and_only_warns_on_a_few_repeated_pairs():
    assert validate._distinct_status(0, 0) == "PASS" and validate._distinct_status(5, 0) == "FAIL"
    assert validate._distinct_status(95, 100) == "PASS" and validate._distinct_status(50, 100) == "FAIL"


def test_skew_calibration_keeps_the_real_rows_per_value(spark):
    # a key with ~300 rows per value and moderate skew (e.g. Gini 0.29, top-10% 0.21):
    # sampled at 4 rows per value, random noise alone looked like that skew and Uniform was picked
    from synth import profiler
    target = {"top1": 0.0, "top10pct": 0.212, "gini": 0.288, "coverage": 1.0}
    label, dist, cal = derive.calibrate_index(spark, target, 139_000_000, 22_500_000_000 * 300 // 162, 42)
    assert label != "Uniform", label
    assert abs(cal["candidate"]["gini"] - 0.288) < 0.08 and abs(cal["candidate"]["top10pct"] - 0.212) < 0.06, cal


def test_composite_key_with_a_high_cardinality_second_column_stays_unique(spark, tmp_path):
    # e.g. id (~8 rows per id, a member of a key domain) + source (many values,
    # filtered on by the SQL) are unique together
    s = "composite_test"
    spark.sql(f"DROP DATABASE IF EXISTS {s} CASCADE")
    spark.sql(f"CREATE DATABASE {s}")
    spark.range(1_000).select(F.col("id").cast("bigint").alias("gid")).write.saveAsTable(f"{s}.anchor")
    spark.range(80_000).select((F.col("id") / 8).cast("bigint").alias("gid"),
                               F.substring(F.sha2((F.col("id") % 20_000).cast("string"), 256), 1, 10).alias("src")) \
        .write.saveAsTable(f"{s}.profile")
    lit = spark.table(f"{s}.profile").first()["src"]
    sql = tmp_path / "q.sql"
    sql.write_text(f"SELECT p.gid FROM profile p JOIN anchor a ON p.gid = a.gid WHERE p.src = '{lit}';\n")
    tables, facts = pipeline.plan_tables(spark, "spark_catalog", s, "@queries", str(sql), "x_", log=lambda m: None)
    profiles = {pipeline.short_name(t): pipeline.profile_source(spark, t, facts, 100) for t in tables}
    settings = dict(scale=1.0, date_mode="extend", top_n=100, seed=8, source_prefix="", target_prefix="x_",
                    target_catalog="spark_catalog", target_schema=s, copy_max_rows=0, grow_ids=True)
    cfg, rel = pipeline.derive_all(spark, tables, profiles, facts, settings, False, str(tmp_path / "c.yaml"),
                                   log=lambda m: None)
    assert [(c["table"], c["columns"]) for c in rel.composite_keys] == [("profile", ["gid", "src"])]
    assert "consecutive values" in cfg["provenance"]["x_profile"]["src"]["details"]["index"]
    df = dg_generate(spark, DataGenPlan.model_validate(cfg["plan"]))["x_profile"]
    got = df.agg(F.count("*").alias("n"), F.countDistinct("gid", "src").alias("pairs"),
                 F.countDistinct("src").alias("srcs")).first()
    assert got["pairs"] == got["n"] == 80_000, got  # no repeated (gid, src) pair
    assert 15_000 <= got["srcs"] <= 21_000, got  # the second column keeps its distinct count
