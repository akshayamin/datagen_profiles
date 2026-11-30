# Databricks notebook source
# MAGIC %md
# MAGIC # 2 · Generate the scaled tables from the derived config
# MAGIC
# MAGIC Loads the YAML written by `01_profile_and_derive` (including any edits to its `plan:` section) and writes the
# MAGIC targets it names:
# MAGIC
# MAGIC * small code lookups marked `copy: true` are copied unchanged; every other table is generated with dbldatagen core;
# MAGIC * each target gets the **source's exact DDL**: column order, types (DECIMAL precision, CHAR lengths), NOT NULL,
# MAGIC   comments, partitioning / liquid clustering;
# MAGIC * on Delta, existing targets are replaced with `CREATE OR REPLACE TABLE` (history and grants are kept);
# MAGIC * informational PK/FK constraints are added for the identified keys (widget `add_constraints`).
# MAGIC
# MAGIC The same config and seed always produce the same rows. Run one copy at a time. `only` limits the run to a
# MAGIC comma list of target names (their parents must already exist).

# COMMAND ----------

# MAGIC %pip install --no-index --no-deps ./wheels/dbldatagen-0.4.0.post2-py3-none-any.whl ./wheels/sqlglot-30.26.0-py3-none-any.whl

# COMMAND ----------

try:
    dbutils.library.restartPython()  # noqa: F821 - notebook only
except NameError:
    pass

# COMMAND ----------

import os
import sys
import time

BASE = os.getcwd()
if BASE not in sys.path:
    sys.path.insert(0, BASE)

from synth import generate  # noqa: E402
from synth.nb import flag, param, show  # noqa: E402

_dbutils = globals().get("dbutils")
_display = globals().get("display")

CONFIG_PATH = param(_dbutils, "config_path", os.path.join(BASE, "configs", "config.yaml"))
ADD_CONSTRAINTS = flag(param(_dbutils, "add_constraints", "yes", "add_constraints (UC PK/FK)"))
TABLE_FORMAT = param(_dbutils, "table_format", "delta", "table_format (delta | iceberg)")
CREATE_TABLES = flag(param(_dbutils, "create_tables", "yes",
                           "create_tables (yes: (re)create each target; no: insert into tables created beforehand)"))
OPTIMIZE = param(_dbutils, "optimize", "no", "optimize (no | yes: OPTIMIZE clustered tables after writing | only)").lower()
assert OPTIMIZE in ("no", "yes", "only"), "optimize must be no, yes or only"
MIN_WRITE_TASKS = int(param(_dbutils, "min_write_tasks", "0",
                            "min_write_tasks (at least this many write tasks for 100M+ row tables; e.g. cluster cores)") or 0)
ONLY = [x.strip() for x in param(_dbutils, "only", "", "only (comma list of target names; empty = all)").split(",")
        if x.strip()]
_t0 = time.time()


def log(msg):
    print(f"{time.strftime('%H:%M:%S')} (+{time.time() - _t0:,.0f}s) {msg}", flush=True)


def get_spark():
    try:
        return spark  # noqa: F821 - provided by the Databricks runtime
    except NameError:
        from databricks.connect import DatabricksSession
        return DatabricksSession.builder.serverless(True).getOrCreate()


session = get_spark()
cfg = generate.load_config(CONFIG_PATH)
log(f"config: {CONFIG_PATH}")
show(session, [{"source": pt["source"], "target": pt["target"], "rows": f"{pt['rows']:,}",
                "how": "copied" if pt.get("copy") else "generated"} for pt in cfg["post"]["tables"]
               if not ONLY or pt["name"] in ONLY], _display)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate and write

# COMMAND ----------

generate.check_targets_differ(cfg)  # never write over a source table
if OPTIMIZE != "only":
    counts = generate.generate_tables(session, cfg, table_format=TABLE_FORMAT, add_constraints=ADD_CONSTRAINTS,
                                      create=CREATE_TABLES, log=log, only=ONLY or None,
                                      min_partitions=MIN_WRITE_TASKS or None)
    show(session, [{"target": t, "rows": f"{n:,}"} for t, n in counts.items()], _display)
if OPTIMIZE in ("yes", "only"):  # liquid clustering: big inserts are clustered by OPTIMIZE, not on write
    generate.optimize_tables(session, cfg, only=ONLY or None, log=log)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sample rows

# COMMAND ----------

for pt in cfg["post"]["tables"]:
    if ONLY and pt["name"] not in ONLY:
        continue
    print(pt["target"])
    sample = session.table(pt["target"]).limit(5)
    _display(sample) if _display else sample.show(truncate=False)
