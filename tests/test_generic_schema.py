"""A source unlike the demo_ tables, to exercise the generic paths.

String PK/FK, CHAR/VARCHAR columns, lowercase names, nulls, an all-null column, a 300-value categorical whose rare
value is used by a query, integer codes, a skewed double, and date_mode=densify at 2x.
"""

import pytest
from synth import derive, generate, profiler, relationships, sqlparse_util, validate

SQL = """
select s.city, count(*) n, sum(f.amount) amt
from shop.fact_sales f join shop.dim_store s on f.store_key = s.store_key
where s.city in ('city_299') and f.status_cd = 3 and f.sold_ts >= TIMESTAMP'2023-06-01 00:00:00'
group by s.city;
select region_cd, count(*) from shop.dim_store where region_cd = 'NE' group by region_cd;
"""


@pytest.fixture(scope="module")
def shop(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS shop")
    spark.sql("DROP TABLE IF EXISTS shop.fact_sales")
    spark.sql("DROP TABLE IF EXISTS shop.dim_store")
    spark.sql("""CREATE TABLE shop.dim_store (store_key varchar(10) NOT NULL COMMENT 'business key',
                 store_nm string, region_cd char(2), city string, open_dt date, legacy_note string) USING parquet
                 COMMENT 'stores'""")
    spark.sql("""
        INSERT INTO shop.dim_store
        SELECT concat('ST', lpad(cast(id as string), 5, '0')),
               concat(chr(97 + cast(rand(1) * 26 as int)), chr(97 + cast(rand(12) * 26 as int)),
                      chr(97 + cast(rand(13) * 26 as int)), chr(97 + cast(rand(14) * 26 as int)),
                      chr(97 + cast(rand(15) * 26 as int)), ' store'),
               CASE WHEN rand(2) < 0.05 THEN NULL ELSE element_at(array('NE', 'SE', 'MW', 'WC'),
                    1 + cast(rand(3) * 4 as int)) END,
               concat('city_', cast(pow(rand(4), 3) * 300 as int)),
               CASE WHEN rand(5) < 0.1 THEN NULL ELSE date_add(DATE'2000-01-01', cast(rand(6) * 8000 as int)) END,
               cast(NULL as string)
        FROM range(1, 401) AS t(id)""")
    spark.sql("""CREATE TABLE shop.fact_sales (sale_id bigint NOT NULL, store_key varchar(10), qty int,
                 amount double, status_cd int, sold_ts timestamp) USING parquet""")
    spark.sql("""
        INSERT INTO shop.fact_sales
        SELECT id, concat('ST', lpad(cast(1 + cast(pow(rand(7), 2) * 400 as int) as string), 5, '0')),
               1 + cast(rand(8) * 5 as int), round(exp(rand(9) * 6), 2),
               element_at(array(1, 1, 1, 2, 3), 1 + cast(rand(10) * 5 as int)),
               timestamp_seconds(1672531200 + cast(rand(11) * 31536000 as bigint))
        FROM range(1, 5001) AS t(id)""")
    # make sure the rare city the query filters on exists exactly once
    spark.sql("INSERT INTO shop.dim_store VALUES ('ST00401', 'zzzzz store', 'NE', 'city_299', DATE'2010-01-01', NULL)")
    return ["spark_catalog.shop.dim_store", "spark_catalog.shop.fact_sales"]


def test_generic_schema_round_trip(spark, shop, tmp_path):
    cols = {t.split(".")[-1]: [f.name for f in spark.table(t).schema.fields] for t in shop}
    facts = sqlparse_util.analyze_queries(SQL, cols)
    assert facts.joins and ("dim_store", "city") in facts.literals
    profiles = {}
    for t in shop:
        short = t.split(".")[-1]
        crit = facts.critical(short)
        profiles[short] = profiler.profile_table(spark, t, top_n=50, critical=crit,
                                                 query_literals=profiler.literal_columns(facts.literals, short),
                                                 full_value_columns={c for c, r in crit.items() if "join" in r})
    rel = relationships.identify(spark, profiles, facts, top_n=50)
    assert rel.primary_keys["dim_store"]["columns"] == ["store_key"]
    assert [(lk["kind"], lk["child_column"], lk["parent_table"]) for lk in rel.links] == [
        ("fk", "store_key", "dim_store")]

    settings = derive.Settings(scale=2, date_mode="densify", top_n=50, seed=3, source_prefix="",
                               target_prefix="gen_", target_catalog="spark_catalog", target_schema="shop")
    cfg = derive.derive_config(spark, profiles, rel, facts, settings)
    prov = cfg["provenance"]
    assert prov["gen_dim_store"]["store_key"]["rule"].startswith("key domain")
    assert prov["gen_dim_store"]["store_nm"]["rule"] == "high-cardinality: string_format"
    assert prov["gen_dim_store"]["legacy_note"]["rule"] == "always NULL"
    assert prov["gen_fact_sales"]["status_cd"]["rule"].startswith("categorical")
    assert prov["gen_fact_sales"]["amount"]["rule"].startswith("number")
    assert "city_299" in str(prov["gen_dim_store"]["city"]["details"])  # rare, but a query filters on it

    path = str(tmp_path / "generic.yaml")
    generate.save_config(cfg, path)
    generate.generate_tables(spark, generate.load_config(path),
                             table_format="parquet", add_constraints=False, log=lambda *_: None)
    store = spark.table("spark_catalog.shop.gen_dim_store")
    assert store.where("store_nm != lower(store_nm)").count() == 0  # lowercase like the source
    assert store.count() == 802 and spark.table("spark_catalog.shop.gen_fact_sales").count() == 10000
    assert store.where("city = 'city_299'").count() > 0

    checks, _ = validate.validate(spark, cfg, profiles, [("q", SQL)], run_queries="all")
    failed = [f"{c['column']} {c['check']}: {c['source']} | {c['target']} | {c['note']}"
              for c in checks if c["status"] == "FAIL"]
    assert not failed, failed
