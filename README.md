# Synthetic benchmark data from source profiles

This toolkit builds a synthetic copy of a set of Databricks tables, for running a SQL benchmark without the original
data. The owner of the data runs a **read-only profiling notebook** on their tables and SQL workload and sends back two
files: a generation plan (YAML) and per-column statistics (JSON). No rows are copied, except optional small lookup
tables that the owner reviews first. From those files the plan is re-derived for the target workspace, the tables are
generated at the same (or a scaled) size, validated against the profiles, clustered, and the benchmark is run and
compared query by query.

Generation uses [dbldatagen](https://github.com/databrickslabs/dbldatagen) (`wheels/`, installed offline).

```mermaid
flowchart LR
  subgraph S["Source workspace (data owner)"]
    P1["01_profile_and_derive<br/>profiles + plan (YAML/JSON)"]
    P7["07_column_sizes<br/>storage layout (JSON)"]
    QH["query history export<br/>(benchmark baseline)"]
  end
  subgraph T["Target workspace"]
    R["tools/rederive.py<br/>re-derive at target scale<br/>+ DDL with source layout"]
    D["DDL: create empty tables"]
    G["02_generate"]
    V["03_validate"]
    O["05_optimize (OPTIMIZE FULL)"]
    B["08_benchmark"]
    C["tools/compare_benchmark.py"]
  end
  P1 --> R --> D --> G --> V --> O --> B --> C
  QH --> C
  P7 -. size model .-> R
```

## Contents

| Path | What it is |
|---|---|
| `01_profile_and_derive.py` | **Run at the source.** Profiles the tables the SQL uses and writes the plan + profiles. See [`CUSTOMER_README.md`](CUSTOMER_README.md) |
| `07_column_sizes.py` | **Run at the source** (optional). Per-column storage layout: distinct values, value length, runs, in stored order. PySpark only, no data values in the output |
| `02_generate.py` | Generates the tables of a config (all, or `only=` a list), INSERT OVERWRITE into existing targets |
| `03_validate.py` | Compares generated tables with the source profiles: row counts, nulls, distinct counts, value shares, key domains, skew, joins |
| `04_inspect.py` | Read-only: files, size, clustering and history of the generated tables |
| `05_optimize.py` | `OPTIMIZE ... FULL` (liquid clustering) for a list of tables; meant for serverless, next to generation |
| `06_watch_run.py` | Waits for a task of another job run and succeeds/fails with it, to attach email alerts to a running job |
| `08_benchmark.py` | Runs a folder of `.sql` files on an existing SQL warehouse one at a time (no result cache), then saves per-query metrics from query history; `only=` for subsets |
| `09_benchmark_beaker.ipynb` | The same benchmark with [beaker](https://github.com/goodwillpunning/beaker): creates/updates the warehouse `<prefix> <type> <size>`, runs the queries, stops it, appends metrics to a table. Use it to run exactly what the source side ran |
| `synth/` | The library the notebooks import: profiler, relationships, derive (plan builder), generate, validate |
| `tools/rederive.py` | Re-derives a returned plan with new settings (scale, target catalog/schema/prefix) and the source's table layout (clustering, properties); writes the target DDL script |
| `tools/compare_benchmark.py` | Compares an `08_benchmark` result with the source's query-history export: time, bytes read, rows, spill per query |
| `tools/table_inventory.py` | Lists tables, sizes and row counts of a schema |
| `tests/` | Local tests on a small demo star schema (pytest, local Spark) |
| `wheels/` | dbldatagen and sqlglot wheels for offline installs; `beaker-2.0.0` (Apache 2.0) for `09_benchmark_beaker` |

## Requirements

- Databricks serverless (environment version 6 or later: pydantic 2 and pyyaml are included) or a cluster with DBR 15+.
  The notebooks install the two wheels with `%pip install --no-index --no-deps ./wheels/...`, so no package index is needed.
- Generation of large tables: a cluster sized for the data (e.g. 32 × 32-core workers wrote ~0.5B values/s). Small and
  medium tables run fine on serverless.
- For managed Iceberg targets with liquid clustering, the source's `iceberg.enableDeletionVectors=false` and
  `iceberg.enableRowTracking=false` are copied into the DDL (`tools/rederive.py --layout-from-details`).

## Workflow

### 1. Profile at the source
Send the owner `01_profile_and_derive.py`, `synth/`, `wheels/` and [`CUSTOMER_README.md`](CUSTOMER_README.md). They
return `<prefix>config.yaml` and `<prefix>config_profiles.json`. Optionally also `07_column_sizes.py` (its JSON shows how
compressible each column is at the source) and an export of the benchmark's query history and `DESCRIBE DETAIL` of the
tables (layout and sizes).

### 2. Re-derive for the target
```
python tools/rederive.py --config returned/config.yaml --profiles returned/config_profiles.json \
    --out out/bench_config.yaml --set scale=1 target_catalog=my_catalog target_schema=bench target_prefix= \
    --layout-from-details table_details.csv --table-format iceberg --ddl-out out/00_create_tables.sql
```
Runs on local Spark (skew calibration generates small candidate tables); never reads source data. `scale=1` keeps the
source row counts; key ranges and value formats are re-planned for the new size. Review the DDL, then run it on the
target (it creates empty tables `IF NOT EXISTS`).

### 3. Generate
Upload the repo folder and the config (`configs/`) to the target workspace, then run `02_generate`:

| Widget | Typical value | Meaning |
|---|---|---|
| `config_path` | `<folder>/configs/bench_config.yaml` | The re-derived config |
| `table_format` | `iceberg` / `delta` | Format of the targets |
| `create_tables` | `no` | `no` when the DDL already created them (keeps clustering and properties) |
| `add_constraints` | `no` | Add PK/FK constraints after writing |
| `only` | `t1,t2` | Tables to (re)generate; empty = all. Each write replaces the table's rows (INSERT OVERWRITE), so reruns are safe |
| `min_write_tasks` | `1024` | At least this many write tasks for 100M+ row tables (keep every core busy) |
| `optimize` | `no` / `yes` / `only` | Run OPTIMIZE after writing, or only OPTIMIZE |

Each write checks that the written row count equals the plan. Generate big tables in batches, largest last.

### 4. Validate
`03_validate` with the same `config_path`; `only=` limits it to the tables just generated (otherwise every non-empty
target is profiled). `fail_on_fail=yes` makes a job task fail on any FAIL. The profiles file is found next to the config.
Checks that need the source tables are skipped automatically when they aren't reachable.

### 5. Cluster
`05_optimize` with `catalog`, `schema`, `tables` (serverless). Run it after validation, and never on a table that's being
written at the same time.

### 6. Performance testing (benchmark and compare)

| Script | Use it for | Output |
|---|---|---|
| `09_benchmark_beaker.ipynb` | Running the suite **the way the source side ran it** ([beaker](https://github.com/goodwillpunling/beaker) 2.0.0, bundled in `wheels/`): it creates or updates the warehouse `<warehouse_prefix> <warehouse_type> <size>`, runs every query file one at a time with the result cache off, appends the per-query metrics to a table, and stops the warehouse | Delta table `<results_catalog>.<results_schema>.<results_table>` (same columns as a query-history export) |
| `08_benchmark.py` | Quick runs and subsets (`only=q001,q002`) on an existing warehouse, without beaker: one statement at a time through the Statement Execution API, a unique comment per query so the result cache can't answer | `results/bench_<label>-<id>.json` next to the notebook |
| `tools/compare_benchmark.py` | Comparing a run with the source's run: totals, per-query time / bytes read / rows read / spill, the biggest time differences, and queries whose row counts differ | Printed report, optional `--json-out` |

Query files: one or more statements per `.sql` file, each starting with a `--<query id>--` line and ending with `;` (beaker's format; `08_benchmark` runs one statement per file). Tables are unqualified and resolve to the catalog and schema you pass.

**Run with beaker (`09_benchmark_beaker.ipynb`).** Import the notebook next to `wheels/` and a `queries/` folder, then set the widgets (or the same names as job parameters):

| Widget | Typical value | Meaning |
|---|---|---|
| `warehouse_prefix` | `bench_iter_01` | A new one per iteration: each iteration gets its own warehouse, like the source side's runs |
| `warehouse_type`, `warehouse_sizes` | `serverless`, `X-Large` | Match the source side's warehouse |
| `min_clusters`, `max_clusters` | `1`, `1` | No scaling |
| `catalog_name`, `schema_name` | your generated tables | Where the unqualified table names resolve |
| `query_path` | `queries/` | Folder of `.sql` files (or one file) |
| `concurrency`, `query_repetition_count` | `1`, `1` | Sequential, each query once |
| `results_cache_enabled`, `disk_cache_enabled` | `False`, `False` | No result cache; no table pre-warming |
| `results_catalog`, `results_schema`, `results_table` | e.g. `main`, `bench_results`, `query_metrics` | Where the metrics are appended (the schema is created if needed) |
| `results_schema_location` | empty, or an `s3://…` path | `MANAGED LOCATION` for a new results schema, when the catalog's default storage isn't writable |

It needs permission to create SQL warehouses (and to create personal access tokens, preferably: it creates a 12 h token for beaker's SQL connections and falls back to the notebook's session token), `CREATE SCHEMA` on the results catalog, and PyPI access for `databricks-sql-connector` and `databricks-sdk` (or add `--no-index --find-links <wheel folder>` to the install cell). It runs on serverless or a cluster, and stops the warehouse at the end, also when a run fails. **Smoke-test first** with `query_path` pointing at a folder of two fast queries: it checks the install, the token, the warehouse creation and the results table in a few minutes.

**Compare with the source side.** Export the iteration's rows from the metrics table as CSV (`SELECT * FROM <results table> WHERE warehouse_name = 'bench_iter_01 serverless X-Large'`), or use an `08_benchmark` JSON, then:
```
python tools/compare_benchmark.py --ours bench_iter_01.csv \
    --baseline source_iter_01.csv source_iter_02.csv source_iter_03.csv --json-out compare.json
```
`--baseline` takes the source side's query-history export (several files = several iterations: the first is compared, and the median of all is shown). Queries are matched by their `--<word>-<NNN>--` tag (`--name-regex` to change it) or, failing that, by their text against `--queries-dir`.

**Run with `08_benchmark`.** Widgets `warehouse_id`, `catalog`, `schema`, `queries_dir` (folder next to the notebook or an absolute path), optional `only`, `timeout_s` (per query) and `label`.

## Tests
```
pip install wheels/dbldatagen-0.4.0.post2-py3-none-any.whl wheels/sqlglot-30.26.0-py3-none-any.whl pyspark pyyaml pytest
pytest -q            # ~2 min on local Spark; -m slow for the longer runs
```

## Known limitations
- **On-disk size.** High-cardinality columns are drawn per row, so their values don't repeat in runs. A source whose
  values repeat in blocks (e.g. built by appending copies) compresses much better: expect the synthetic tables to be
  larger, and queries that read wide columns (`SELECT *`, wide shuffles) to read and spill more. `07_column_sizes`
  measures the source side.
- **Key skew.** Domain anchors spread rows evenly over their values; the calibrated Zipf candidates match Gini and
  top-10% share but make the hottest key far hotter than real data, so they're off for anchors. Validation reports the
  skew difference (WARN/FAIL on the "rows-per-value shape" checks).
- **Tiny overlaps.** Join overlaps are measured on a key-hash sample. Very small overlaps (a few dozen shared keys) can
  be lost or come out larger, which changes the row counts of queries that depend on them.
- **Plans.** Some join + aggregate queries depend on table statistics: compare plans (`EXPLAIN`) with the source
  side's, and add statistics only where the source has them, on those columns only (`ANALYZE TABLE ... COMPUTE
  STATISTICS FOR COLUMNS <join/group-by columns>`). Avoid `FOR ALL COLUMNS` on wide tables: every query then fetches
  more metadata at planning time, and the setup no longer matches the source's.
