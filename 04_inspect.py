# Databricks notebook source
# MAGIC %md
# MAGIC # 4 · Inspect generated tables (read-only): history, files, size, clustering
# MAGIC Widgets: `catalog`, `schema`, and `tables` (comma list of table names; empty = every table in the schema).

# COMMAND ----------

import json
dbutils.widgets.text("catalog", "")  # noqa: F821
dbutils.widgets.text("schema", "")  # noqa: F821
dbutils.widgets.text("tables", "", "tables (comma list; empty = all)")  # noqa: F821
CATALOG, SCHEMA = dbutils.widgets.get("catalog").strip(), dbutils.widgets.get("schema").strip()  # noqa: F821
assert CATALOG and SCHEMA, "set the catalog and schema widgets"
names = [t.strip() for t in dbutils.widgets.get("tables").split(",") if t.strip()] or \
    [r["tableName"] for r in spark.sql(f"SHOW TABLES IN `{CATALOG}`.`{SCHEMA}`").collect()]  # noqa: F821
for t in names:
    fqn = f"`{CATALOG}`.`{SCHEMA}`.`{t}`"
    d = spark.sql(f"DESCRIBE DETAIL {fqn}").first().asDict()  # noqa: F821
    h = [r.asDict() for r in spark.sql(f"DESCRIBE HISTORY {fqn}").select("version", "timestamp", "operation", "operationMetrics").collect()]  # noqa: F821
    ops = [{"v": r["version"], "op": r["operation"], "ts": str(r["timestamp"])[11:19],
            "files_added": (r["operationMetrics"] or {}).get("numAddedFiles") or (r["operationMetrics"] or {}).get("numFiles"),
            "files_removed": (r["operationMetrics"] or {}).get("numRemovedFiles")} for r in sorted(h, key=lambda r: r["version"])]
    print(json.dumps({"table": t, "format": d.get("format"), "numFiles": d.get("numFiles"), "sizeInBytes": d.get("sizeInBytes"),
                      "clusteringColumns": d.get("clusteringColumns"), "history": ops}, default=str))
