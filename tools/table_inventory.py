# Databricks notebook source
# MAGIC %md
# MAGIC # Table inventory: row counts and sizes (Unity Catalog managed Iceberg tables)
# MAGIC
# MAGIC For each table in a schema: rows, size of the current snapshot's data files, files, partition / clustering
# MAGIC columns and column count. Read-only, apart from the optional `output_table`.
# MAGIC
# MAGIC * **Tables**: `all`, a comma list, or a pattern such as `seg_*`; filtered to the formats in `formats` (default
# MAGIC   `ICEBERG`; `all` for every format). To pin the list in the notebook instead, set `TABLES_OVERRIDE` below.
# MAGIC * **Rows**: an exact `COUNT(*)`.
# MAGIC * **Size**: from table metadata (`DESCRIBE DETAIL`; table statistics as a fallback). Managed storage can't be
# MAGIC   listed directly, and nothing here reads the data files except the count.

# COMMAND ----------

dbutils.widgets.text("catalog", "", "catalog")  # noqa: F821
dbutils.widgets.text("schema", "", "schema")  # noqa: F821
dbutils.widgets.text("tables", "all", "tables (all | comma list | pattern)")  # noqa: F821
dbutils.widgets.text("formats", "ICEBERG", "formats (ICEBERG | DELTA,ICEBERG | all)")  # noqa: F821
dbutils.widgets.text("parallelism", "8", "parallelism")  # noqa: F821
dbutils.widgets.text("output_table", "", "output_table (optional, catalog.schema.table)")  # noqa: F821

# Override: a non-empty list here is used instead of the `tables` widget, e.g. ["orders", "order_lines"]
TABLES_OVERRIDE = []

# COMMAND ----------

import fnmatch
import re
import time
from concurrent.futures import ThreadPoolExecutor

CATALOG = dbutils.widgets.get("catalog").strip()  # noqa: F821
SCHEMA = dbutils.widgets.get("schema").strip()  # noqa: F821
TABLES = dbutils.widgets.get("tables").strip() or "all"  # noqa: F821
FORMATS = {f.strip().upper() for f in dbutils.widgets.get("formats").split(",") if f.strip()}  # noqa: F821
PARALLELISM = max(1, int(dbutils.widgets.get("parallelism") or 8))  # noqa: F821
OUTPUT_TABLE = dbutils.widgets.get("output_table").strip()  # noqa: F821
assert CATALOG and SCHEMA, "set the catalog and schema widgets"


def human(n):
    if n is None:
        return None
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024:
            return f"{n:,.1f} {unit}"
        n /= 1024
    return f"{n:,.1f} PB"


def fqn(name):
    return f"`{CATALOG}`.`{SCHEMA}`.`{name}`"


def tables_to_check():
    """[(name, table_type, format)] from information_schema, filtered by the tables and formats widgets."""
    rows = spark.sql(  # noqa: F821
        f"SELECT table_name, table_type, data_source_format FROM `{CATALOG}`.information_schema.tables "
        f"WHERE table_schema = '{SCHEMA}' ORDER BY table_name").collect()
    found = {r["table_name"].lower(): (r["table_name"], r["table_type"], r["data_source_format"]) for r in rows}
    if TABLES_OVERRIDE or (TABLES.lower() != "all" and "*" not in TABLES):
        wanted = TABLES_OVERRIDE or [t.strip() for t in TABLES.split(",") if t.strip()]
        missing = [t for t in wanted if t.lower() not in found]
        if missing:
            print("not found in the schema:", missing)
        picked = [found[t.lower()] for t in wanted if t.lower() in found]
    else:
        pattern = "*" if TABLES.lower() == "all" else TABLES.lower()
        picked = [v for k, v in found.items() if fnmatch.fnmatch(k, pattern)]
    if "ALL" not in FORMATS:
        skipped = [n for n, _, f in picked if (f or "").upper() not in FORMATS]
        if skipped:
            print(f"skipped {len(skipped)} table(s) not in formats {sorted(FORMATS)}: {skipped}")
        picked = [p for p in picked if (p[2] or "").upper() in FORMATS]
    return picked


def statistics(table):
    """(bytes, rows) from the 'Statistics' line of DESCRIBE TABLE EXTENDED, when the table has statistics."""
    for r in spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect():  # noqa: F821
        if (r["col_name"] or "").strip() == "Statistics":
            m = re.match(r"([\d,]+) bytes(?:, ([\d,]+) rows)?", (r["data_type"] or "").strip())
            if m:
                return int(m.group(1).replace(",", "")), int(m.group(2).replace(",", "")) if m.group(2) else None
    return None, None


def inventory(item):
    name, table_type, fmt = item
    t0, table = time.time(), fqn(name)
    row = {"table": f"{CATALOG}.{SCHEMA}.{name}", "type": table_type, "format": fmt, "rows": None,
           "size_bytes": None, "size": None, "size_source": None, "files": None, "bytes_per_row": None,
           "partition_columns": None, "clustering_columns": None, "columns": None, "last_modified": None,
           "seconds": None, "error": None}
    try:
        if "VIEW" in (table_type or "").upper():
            row["error"] = "view: skipped"
            return row
        row["columns"] = len(spark.table(table).columns)  # noqa: F821
        try:
            d = spark.sql(f"DESCRIBE DETAIL {table}").first().asDict()  # noqa: F821
            row["size_bytes"], row["files"] = d.get("sizeInBytes"), d.get("numFiles")
            row["size_source"] = "describe detail" if d.get("sizeInBytes") is not None else None
            row["partition_columns"] = ", ".join(d.get("partitionColumns") or []) or None
            row["clustering_columns"] = ", ".join(d.get("clusteringColumns") or []) or None
            row["last_modified"] = str(d["lastModified"]) if d.get("lastModified") else None
        except Exception as e:  # noqa: BLE001 - fall back to statistics below
            row["error"] = f"describe detail: {str(e).splitlines()[0][:150]}"
        if row["size_bytes"] is None:
            size, _ = statistics(table)
            if size is not None:
                row["size_bytes"], row["size_source"] = size, "table statistics"
        row["rows"] = spark.table(table).count()  # noqa: F821
        row["size"] = human(row["size_bytes"])
        if row["rows"] and row["size_bytes"] is not None:
            row["bytes_per_row"] = round(row["size_bytes"] / row["rows"], 1)
    except Exception as e:  # noqa: BLE001 - report and carry on with the other tables
        row["error"] = str(e).splitlines()[0][:300]
    finally:
        row["seconds"] = round(time.time() - t0, 1)
    return row


# COMMAND ----------

items = tables_to_check()
print(f"{len(items)} table(s) in {CATALOG}.{SCHEMA}, {PARALLELISM} at a time")
with ThreadPoolExecutor(PARALLELISM) as pool:
    results = list(pool.map(inventory, items))
results.sort(key=lambda r: -(r["size_bytes"] or 0))

counted = [r for r in results if r["rows"] is not None]
print(f"total: {sum(r['rows'] for r in counted):,} rows, {human(sum(r['size_bytes'] or 0 for r in counted))} "
      f"across {len(counted)} table(s)")
for r in results:
    if r["error"]:
        print(f"  {r['table']}: {r['error']}")

schema = ("table string, type string, format string, rows long, size_bytes long, size string, size_source string, "
          "files long, bytes_per_row double, partition_columns string, clustering_columns string, columns int, "
          "last_modified string, seconds double, error string")
df = spark.createDataFrame(results, schema)  # noqa: F821
display(df)  # noqa: F821

# COMMAND ----------

if OUTPUT_TABLE:
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(OUTPUT_TABLE)
    print(f"saved to {OUTPUT_TABLE}")
