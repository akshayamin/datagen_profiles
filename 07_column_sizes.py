# Databricks notebook source
# MAGIC %md
# MAGIC # 7 · Storage layout profile of the source tables (read-only, PySpark only)
# MAGIC
# MAGIC For each table in `catalog`.`schema` (or the `tables` list):
# MAGIC 1. `DESCRIBE DETAIL`: size on disk, number of files, row count, clustering keys.
# MAGIC 2. The first rows of the table **in stored order** (`LIMIT`, which reads only the first data files), at most
# MAGIC    `cells` values (rows x columns).
# MAGIC 3. One aggregation over those rows, per column: distinct values, NULL share, average value length (bytes), and the
# MAGIC    number of **runs** (consecutive rows with the same value). These show how compressible each column is.
# MAGIC
# MAGIC **Nothing is written to any table; the only output is the result JSON.** It holds only column names, types and
# MAGIC numbers (sizes, counts): **no data values**. It's printed below and saved at `output_path`; please send that file
# MAGIC back.
# MAGIC
# MAGIC Runs on serverless or any cluster; uses only PySpark. Takes well under a minute per table.

# COMMAND ----------

import json, os, time
from pyspark.sql import functions as F, types as T
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "")  # noqa: F821
dbutils.widgets.text("schema", "")  # noqa: F821
dbutils.widgets.text("tables", "", "tables (comma list; empty = every table in the schema)")  # noqa: F821
dbutils.widgets.text("cells", "40000000", "values read per table (rows x columns)")  # noqa: F821
dbutils.widgets.text("output_path", "", "output_path (JSON; empty = next to this notebook)")  # noqa: F821
CATALOG, SCHEMA = dbutils.widgets.get("catalog").strip(), dbutils.widgets.get("schema").strip()  # noqa: F821
assert CATALOG and SCHEMA, "set the catalog and schema widgets"
names = [t.strip() for t in dbutils.widgets.get("tables").split(",") if t.strip()] or \
    sorted(r["tableName"] for r in spark.sql(f"SHOW TABLES IN `{CATALOG}`.`{SCHEMA}`").collect()  # noqa: F821
           if not r["isTemporary"])
CELLS = int(dbutils.widgets.get("cells"))  # noqa: F821
OUT = dbutils.widgets.get("output_path").strip() or os.path.join(os.getcwd(), f"column_sizes_{SCHEMA}.json")  # noqa: F821
print(f"{len(names)} tables in {CATALOG}.{SCHEMA} -> {OUT}")

# COMMAND ----------

FIXED_WIDTH = {T.ByteType: 1, T.ShortType: 2, T.IntegerType: 4, T.LongType: 8, T.FloatType: 4, T.DoubleType: 8,
               T.DateType: 4, T.TimestampType: 8, T.TimestampNTZType: 8, T.BooleanType: 0.125}


def value_and_length(f):
    """A comparable value (nested types as JSON) and its length in bytes."""
    c, dt = F.col(f"`{f.name}`"), f.dataType
    if isinstance(dt, (T.StructType, T.ArrayType, T.MapType)):
        c = F.to_json(c)
        return c, F.octet_length(c)
    if isinstance(dt, (T.StringType, T.BinaryType)):
        return c, F.octet_length(c)
    if isinstance(dt, T.DecimalType):
        return c, F.lit(4 if dt.precision <= 9 else 8 if dt.precision <= 18 else 16)
    return c, F.lit(FIXED_WIDTH.get(type(dt), 8))


def layout(df, n: int) -> dict:
    """Per-column distinct values, NULL share, average length and runs over the first n rows, in one aggregation."""
    fields = df.schema.fields
    first = df.limit(n).withColumn("__rid", F.monotonically_increasing_id())  # one partition after LIMIT: stored order
    w = Window.orderBy("__rid")
    is_first = F.lag("__rid").over(w).isNull()
    cols = []
    for i, f in enumerate(fields):
        v, ln = value_and_length(f)
        cols += [v.alias(f"v{i}"), ln.alias(f"l{i}"),
                 F.when(is_first, F.lit(0)).otherwise((~v.eqNullSafe(F.lag(v).over(w))).cast("int")).alias(f"c{i}")]
    x = first.select(*cols)
    aggs = [F.count(F.lit(1)).alias("rows")]
    for i in range(len(fields)):
        aggs += [F.approx_count_distinct(f"v{i}", 0.01).alias(f"d{i}"), F.sum(F.col(f"v{i}").isNull().cast("int")).alias(f"n{i}"),
                 F.avg(f"l{i}").alias(f"a{i}"), F.sum(f"c{i}").alias(f"r{i}")]
    a = x.agg(*aggs).first().asDict()
    rows = a["rows"] or 0
    out = []
    for i, f in enumerate(fields):
        runs = (a[f"r{i}"] or 0) + 1 if rows else 0
        out.append({"column": f.name, "type": f.dataType.simpleString(), "distinct": int(a[f"d{i}"] or 0),
                    "null_share": round((a[f"n{i}"] or 0) / rows, 4) if rows else None,
                    "avg_length": round(a[f"a{i}"], 2) if a[f"a{i}"] is not None else None,
                    "runs": int(runs), "avg_run_length": round(rows / runs, 2) if runs else None})
    return {"rows": rows, "columns": out}


results = []
for t in names:
    t0 = time.time()
    fqn = f"`{CATALOG}`.`{SCHEMA}`.`{t}`"
    try:
        d = spark.sql(f"DESCRIBE DETAIL {fqn}").first().asDict()  # noqa: F821
        keys = [k if isinstance(k, str) else ".".join(k) for k in (d.get("clusteringColumns") or d.get("partitionColumns") or [])]
        df = spark.table(fqn)  # noqa: F821
        rows = spark.sql(f"SELECT count(*) AS n FROM {fqn}").first()["n"]  # noqa: F821
        n = max(10_000, min(2_000_000, CELLS // max(1, len(df.columns))))
        r = {"table": t, "sizeInBytes": d.get("sizeInBytes"), "numFiles": d.get("numFiles"), "rows": rows,
             "clustering_keys": keys, "sample": layout(df, n), "secs": None}
        r["secs"] = round(time.time() - t0)
    except Exception as e:  # noqa: BLE001 - keep going: one unreadable table shouldn't stop the rest
        r = {"table": t, "error": str(e).splitlines()[0][:300]}
    results.append(r)
    print(f"{t}: " + ("ERROR " + r["error"] if "error" in r else f"{r['sample']['rows']:,} rows sampled in {r['secs']}s"),
          flush=True)

with open(OUT, "w") as fh:
    json.dump({"catalog": CATALOG, "schema": SCHEMA, "tables": results}, fh, indent=1, default=str)
print(f"saved {OUT}")

# COMMAND ----------

# review: per table, the 10 columns with the most runs (column names and numbers only)
for r in results:
    if "error" in r:
        continue
    s = r["sample"]
    print(f"\n{r['table']}: {r['rows']:,} rows, {int(r['sizeInBytes'] or 0) / 1e9:,.1f} GB, {r['numFiles']} files, "
          f"clustering {r['clustering_keys']}; {s['rows']:,} rows sampled")
    for c in sorted(s["columns"], key=lambda c: -c["runs"])[:10]:
        print(f"   {c['column']:40s} {c['type']:12s} distinct {c['distinct']:>10,}  len {c['avg_length']!s:>7s}  "
              f"runs {c['runs']:>10,}  avg run {c['avg_run_length']!s:>9s}")
