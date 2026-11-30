"""Re-derive a returned config with new settings, apply the source's real layout, and write the target DDL script.

    python tools/rederive.py --config returned/customer_3x_config.yaml --profiles returned/customer_3x_config_profiles.json \
        --out out/bench_config.yaml --set scale=1 target_catalog=my_catalog target_schema=bench target_prefix= \
        --layout-from-details bench_table_details.csv --table-format iceberg --ddl-out out/00_create_tables.sql

Runs on local Spark (key-skew calibration generates small candidate tables); it never reads the source tables.
``--layout-from-details`` takes the ``bench_table_details`` export of ``dbsql_benchmark_table_metadata`` (one row per
table, ``DESCRIBE DETAIL`` columns): clustering columns, and the table properties in ``KEEP_PROPERTIES``.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from synth import generate, pipeline  # noqa: E402

# table properties to reproduce. Managed Iceberg sets its own write properties (zstd Parquet) and rejects
# 'write.parquet.compression-codec' and the like; table-specific ones (paths, ids, snapshot history) never apply. Liquid
# clustering on managed Iceberg needs deletion vectors and row tracking off, so those two are copied when the source
# sets them (it does on every clustered table).
KEEP_PROPERTIES = ("iceberg.enableDeletionVectors", "iceberg.enableRowTracking",
                   "iceberg.dataSkippingStatsColumns")  # stats only on these columns, as in the source
# hierarchical liquid clustering isn't set as a property: a managed table created with PARTITIONED BY (cols) gets cols
# as its clustering key and as its hierarchical key
HIERARCHICAL = ("iceberg.liquid.hierarchicalClusteringColumns", "delta.liquid.hierarchicalClusteringColumns")
NUMERIC = {"scale"}


def layout_from_details(path: str) -> dict:
    out = {}
    for r in csv.DictReader(open(path, newline="")):
        props = json.loads(r.get("properties") or "{}")
        clustering = json.loads(r.get("clusteringColumns") or "[]")
        partitions = json.loads(r.get("partitionColumns") or "[]")
        hier = [c.strip() for k in HIERARCHICAL for c in (props.get(k) or "").split(",") if c.strip()]
        if hier:
            extra = [c for c in clustering if c not in hier]
            assert not extra, (f"{r['table_name']}: clustering {clustering} has columns beyond the hierarchical key "
                               f"{hier}; PARTITIONED BY can't express that")
            partitions, clustering = hier, []
        out[r["table_name"].lower()] = {
            "clustering_columns": clustering,
            "partition_columns": partitions,
            "properties": {k: v for k, v in props.items() if k in KEEP_PROPERTIES},
            "size_bytes": int(r["sizeInBytes"]) if r.get("sizeInBytes") else None,
        }
    return out


def ddl_script(cfg: dict, table_format: str) -> str:
    schemas = sorted({pt["target"].rsplit(".", 1)[0] for pt in cfg["post"]["tables"]})
    parts = [f"-- target tables for {len(cfg['post']['tables'])} sources, generated from the config "
             f"(scale {cfg['settings']['scale']}), review before running",
             *[f"CREATE SCHEMA IF NOT EXISTS {s};" for s in schemas]]
    for pt in cfg["post"]["tables"]:
        parts.append(f"\n-- {pt['source']} -> {pt['rows']:,} rows" + (" (copied lookup)" if pt.get("copy") else ""))
        parts.append(generate.table_ddl(pt, table_format, if_not_exists=True) + ";")
    return "\n".join(parts) + "\n"


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--config", required=True)
    ap.add_argument("--profiles", required=True)
    ap.add_argument("--out", required=True, help="new config path (the profiles are copied next to it)")
    ap.add_argument("--set", nargs="*", default=[], metavar="KEY=VALUE", help="settings to override")
    ap.add_argument("--layout-from-details", help="bench_table_details CSV with the source tables' layout")
    ap.add_argument("--table-format", default="delta", help="format for the DDL script (delta | iceberg)")
    ap.add_argument("--ddl-out", help="write CREATE TABLE IF NOT EXISTS statements for the targets here")
    a = ap.parse_args(argv)

    overrides = {}
    for kv in a.set:
        k, _, v = kv.partition("=")
        overrides[k] = float(v) if k in NUMERIC else v
    layout = layout_from_details(a.layout_from_details) if a.layout_from_details else None

    sys.path.insert(0, os.path.join(ROOT, "tests"))
    import local_source  # local Spark for calibration only

    spark = local_source.local_spark()
    cfg = pipeline.rederive(spark, a.config, a.profiles, a.out, overrides, layout)
    if a.ddl_out:
        with open(a.ddl_out, "w") as fh:
            fh.write(ddl_script(cfg, a.table_format))
        print(f"DDL written to {a.ddl_out}")


if __name__ == "__main__":
    main()
