# Databricks notebook source
# MAGIC %md
# MAGIC # 5 · OPTIMIZE FULL (liquid clustering) for generated tables
# MAGIC Runs on serverless, next to generation on the cluster. Never run it on a table that's being written at the same
# MAGIC time (an INSERT OVERWRITE and an OPTIMIZE on one table conflict). Widgets: `catalog`, `schema`, `tables` (comma list).

# COMMAND ----------

import time
dbutils.widgets.text("catalog", "")  # noqa: F821
dbutils.widgets.text("schema", "")  # noqa: F821
dbutils.widgets.text("tables", "", "tables (comma list)")  # noqa: F821
CATALOG, SCHEMA = dbutils.widgets.get("catalog").strip(), dbutils.widgets.get("schema").strip()  # noqa: F821
assert CATALOG and SCHEMA, "set the catalog and schema widgets"
names = [t.strip() for t in dbutils.widgets.get("tables").split(",") if t.strip()]  # noqa: F821
assert names, "set `tables`"
t_all = time.time()
for t in names:
    fqn = f"`{CATALOG}`.`{SCHEMA}`.`{t}`"
    before = spark.sql(f"DESCRIBE DETAIL {fqn}").first()  # noqa: F821
    t0 = time.time()
    spark.sql(f"OPTIMIZE {fqn} FULL")  # noqa: F821
    after = spark.sql(f"DESCRIBE DETAIL {fqn}").first()  # noqa: F821
    print(f"{time.strftime('%H:%M:%S')} {fqn}: OPTIMIZE FULL in {time.time() - t0:,.0f}s; files {before['numFiles']:,} -> "
          f"{after['numFiles']:,}, {after['sizeInBytes'] / 1e9:,.1f} GB", flush=True)
print(f"done in {time.time() - t_all:,.0f}s")
