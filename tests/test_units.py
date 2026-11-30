"""Unit tests for the building blocks: SQL mining, value functions, weighted picks, relationships."""

import local_source as ls
import pytest
from dbldatagen.core import ColumnSpec, DataGenPlan, TableSpec, generate
from dbldatagen.core.spec.schema import ExpressionColumn
from synth import derive, profiler, relationships, sqlparse_util


def test_queries_yield_joins_literals_ranges_and_cross_predicates(columns, sql_text):
    facts = sqlparse_util.analyze_queries(sql_text, columns)
    assert len(facts.queries) == 4
    joins = {(j["left_table"], j["left_column"], j["right_table"], j["right_column"]) for j in facts.joins}
    assert joins == {("demo_dim_customer", "customer_id", "demo_fact_card_txn", "customer_id"),
                     ("demo_dim_merchant", "merchant_id", "demo_fact_card_txn", "merchant_id")}
    assert facts.literals[("demo_dim_merchant", "mcc_cd")] == {"4511", "7011"}
    assert facts.ranges[0]["value"] == ["2025-01-01", "2025-03-31"]
    assert facts.cross_predicates[0]["op"] == "<>"
    assert "join" in facts.roles[("demo_fact_card_txn", "customer_id")]


def test_cte_aliases_resolve_to_base_tables_and_bad_statements_are_skipped():
    cols = {"orders": ["order_id", "cust_id", "status", "amt"], "customers": ["cust_id", "name"]}
    sql = """WITH f AS (SELECT cust_id, try_cast(amt AS DOUBLE) AS a FROM orders WHERE status IN ('A','B')),
             c AS (SELECT cust_id, name FROM customers)
             SELECT c.name, SUM(f.a) FROM f JOIN c ON f.cust_id = c.cust_id GROUP BY c.name;
             SELECT broken FROM ( ;
             SELECT o.cust_id, COUNT(*) OVER (PARTITION BY o.status ORDER BY o.order_id) FROM orders o JOIN orders p
             ON o.cust_id = p.cust_id"""
    facts = sqlparse_util.analyze_queries([("q1", sql)], cols)
    assert facts.joins[0]["left_table"] == "customers" and facts.joins[0]["right_table"] == "orders"
    assert facts.self_joins and facts.self_joins[0]["left_column"] == "cust_id"
    assert len(facts.parse_errors) == 1
    assert facts.casts[("orders", "amt")] == {"DOUBLE"}
    assert {"partition"} <= facts.roles[("orders", "status")]




def _eval(spark, exprs: dict, rows: int = 50):
    cols = [ColumnSpec(name=k, gen=ExpressionColumn(expr=v)) for k, v in exprs.items()]
    from dbldatagen.core.spec.schema import SequenceColumn

    cols.insert(0, ColumnSpec(name="i", gen=SequenceColumn(start=0, step=1)))
    return generate(spark, DataGenPlan(seed=1, tables=[TableSpec(name="t", rows=rows, columns=cols)]))["t"]


def test_icdf_reproduces_knots(spark):
    knots = [[0.0, 10.0], [0.5, 20.0], [0.9, 100.0], [1.0, 1000.0]]
    rows = spark.createDataFrame([(0.0,), (0.25,), (0.5,), (0.95,), (1.0,), (None,)], "u double") \
        .selectExpr(f"{derive.icdf_sql('u', knots)} as x").collect()
    assert [None if r.x is None else round(r.x, 6) for r in rows] == [10.0, 15.0, 20.0, 550.0, 1000.0, None]


def test_lattice_keeps_range_places_literals_and_stays_unique(spark):
    expr = derive.lattice_sql("i", 1000, 7, [1014, 2000003])  # 1014 is on the lattice, 2000003 is not
    vals = [r.x for r in _eval(spark, {"x": expr}, 400).select("x").collect()]
    assert vals[:2] == [1014, 2000003] and len(set(vals)) == len(vals) and min(vals) == 1000


def test_format_strings_are_unique_and_keep_the_format(spark):
    alphabets = ["V", "X", "0", "0", "0123456789", "0123456789", "0123456789"]
    alphabets = derive.widen(alphabets, 20000)
    expr, cap = derive.format_sql("i", alphabets, 17)
    assert cap >= 20000
    vals = [r.x for r in _eval(spark, {"x": expr}, 5000).select("x").collect()]
    assert len(set(vals)) == 5000 and all(v.startswith("VX") and len(v) == 7 and v[2:].isdigit() for v in vals)


def test_int_type_max_and_type_aware_lattice():
    assert derive.int_type_max("smallint") == 32767 and derive.int_type_max("decimal(6,0)") == 999999
    cp = profiler.ColumnProfile(name="mcc", data_type="smallint", family="integer", nullable=True, comment=None,
                                null_fraction=0, distinct=5000, unique_ratio=0.9, min=0, max=29990)
    fn = derive.value_fn(cp, [], 1, key_like=True, needed=15000, type_max=32767)
    assert "pmod" in fn.sql("i") or "* 2)" in fn.sql("i") or "* 1)" in fn.sql("i")


def test_weighted_pick_long_list_matches_weights(spark):
    b = derive.TableBuild("t", 100000)
    vals = [f"v{i}" for i in range(300)]
    cnts = [1000 if i == 7 else 1 + i % 5 for i in range(300)]
    pick = b.weighted_pick("__x", vals, cnts)
    b.exprs.append(ColumnSpec(name="x", gen=ExpressionColumn(expr=pick)))
    df = generate(spark, DataGenPlan(seed=1, tables=[TableSpec(name="t", rows=100000, columns=b.columns())]))["t"]
    share = df.where("x = 'v7'").count() / 100000
    assert abs(share - 1000 / sum(cnts)) < 0.01 and df.select("x").distinct().count() > 250


def test_profiler_detects_string_encodings_and_never_collects_unique_strings(spark, source):
    merchant = profiler.profile_table(spark, f"{ls.CATALOG}.{ls.SCHEMA}.demo_dim_merchant")
    assert merchant.column("merchant_nm").top_values is None and merchant.column("merchant_nm").alphabets
    assert merchant.column("mcc_cd").top_values


@pytest.mark.parametrize("declared", [ls.DECLARED_CONSTRAINTS, None], ids=["with_constraints", "inferred_only"])
def test_relationships_same_with_and_without_constraints(spark, source, columns, sql_text, declared):
    facts = sqlparse_util.analyze_queries(sql_text, columns)
    profiles = {t.split(".")[-1]: profiler.profile_table(
        spark, t, query_literals=profiler.literal_columns(facts.literals, t.split(".")[-1]),
        critical=facts.critical(t.split(".")[-1])) for t in source}
    rel = relationships.identify(spark, profiles, facts, declared=declared)
    assert {t: v["columns"] for t, v in rel.primary_keys.items()} == {
        "demo_dim_customer": ["customer_id"], "demo_dim_merchant": ["merchant_id"], "demo_fact_card_txn": ["txn_id"]}
    fks = {(lk["child_table"], lk["child_column"], lk["parent_table"]) for lk in rel.links if lk["kind"] == "fk"}
    assert fks == {("demo_fact_card_txn", "customer_id", "demo_dim_customer"),
                   ("demo_fact_card_txn", "merchant_id", "demo_dim_merchant")}
    assert len(rel.domains) == 2
    assert [(d["determinant"], d["dependent"]) for d in rel.functional_dependencies] == [("mcc_cd", "mcc_desc")]
    assert [(d["column"], d["source"]) for d in rel.derived_columns] == [("txn_dt", "txn_ts")]
