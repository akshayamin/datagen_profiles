"""Local test source: the demo seed plan (customer / merchant / card transactions), written as demo_* tables."""

from __future__ import annotations

import builtins
import os
import shutil
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)  # datagen_profiles/
REPO = os.path.dirname(ROOT)  # the datagen working folder
QUERIES = os.path.join(HERE, "demo_banking_queries.sql")

CATALOG, SCHEMA = "spark_catalog", "demo_src"
SOURCE_TABLES = ["demo_dim_customer", "demo_dim_merchant", "demo_fact_card_txn"]

# what Unity Catalog would report for these tables (`databricks tables get ...`), used for the
# "with constraints" test case, since local Spark has no PK/FK constraints
DECLARED_CONSTRAINTS = {
    f"{CATALOG}.{SCHEMA}.demo_dim_customer": [
        {"primary_key_constraint": {"child_columns": ["customer_id"], "name": "demo_dim_customer_pk"}}],
    f"{CATALOG}.{SCHEMA}.demo_dim_merchant": [
        {"primary_key_constraint": {"child_columns": ["merchant_id"], "name": "demo_dim_merchant_pk"}}],
    f"{CATALOG}.{SCHEMA}.demo_fact_card_txn": [
        {"primary_key_constraint": {"child_columns": ["txn_id"], "name": "demo_fact_card_txn_pk"}},
        {"foreign_key_constraint": {"child_columns": ["merchant_id"], "name": "demo_fact_card_txn_merchant_id_fk",
                                    "parent_columns": ["merchant_id"],
                                    "parent_table": f"{CATALOG}.{SCHEMA}.demo_dim_merchant"}},
        {"foreign_key_constraint": {"child_columns": ["customer_id"], "name": "demo_fact_card_txn_customer_id_fk",
                                    "parent_columns": ["customer_id"],
                                    "parent_table": f"{CATALOG}.{SCHEMA}.demo_dim_customer"}},
    ],
}


WAREHOUSE = "/tmp/synth_test_warehouse"


def local_spark(persist: bool = False):
    """Local Spark. persist=True keeps tables between processes (file-backed Hive metastore under /tmp)."""
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # Python workers must match the driver's version
    os.environ.setdefault("PYSPARK_SUBMIT_ARGS", "--driver-memory 4g pyspark-shell")  # local JVM heap
    warehouse = WAREHOUSE + ("_persist" if persist else "")
    if not persist:
        shutil.rmtree(warehouse, ignore_errors=True)  # the in-memory catalog starts empty, so must storage
    builder = (SparkSession.builder.master("local[2]").appName("synth_tests")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.sql.warehouse.dir", warehouse)
               .config("spark.sql.session.timeZone", "UTC"))
    if persist:
        builder = builder.config("javax.jdo.option.ConnectionURL",
                                 f"jdbc:derby:;databaseName={warehouse}/metastore_db;create=true").enableHiveSupport()
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def build_source(spark) -> list[str]:
    """(Re)create the three source tables locally from the demo seed plan; returns their names."""
    sys.path.insert(0, HERE)
    builtins.dbutils = types.SimpleNamespace(library=types.SimpleNamespace(restartPython=lambda: None))
    import demo_seed as seed  # noqa: E402 - the hand-written demo plan, used only to fake a source
    from dbldatagen.core import generate

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA}")
    dfs = generate(spark, seed.plan)
    names = []
    for src, df in dfs.items():
        name = src.replace("demo_", "demo_")
        df = df.drop(*seed.DROP_COLUMNS.get(src, []))
        fqn = f"{CATALOG}.{SCHEMA}.{name}"
        spark.sql(f"DROP TABLE IF EXISTS {fqn}")
        df.write.format("parquet").saveAsTable(fqn)
        spark.sql(f"COMMENT ON TABLE {fqn} IS 'local stand-in for {name}'")
        names.append(fqn)
    return names
