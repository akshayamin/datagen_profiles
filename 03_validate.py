# Databricks notebook source
# MAGIC %md
# MAGIC # 3 · Validate the generated tables against their sources
# MAGIC
# MAGIC Read-only, and it does not re-scan the source: the source side comes from the profiles `01` saved next to the
# MAGIC config; only the targets are profiled. Checks:
# MAGIC
# MAGIC * **structure**: row counts, unique keys, FK match rates (100% for FKs; the source's rate for partial FKs and
# MAGIC   overlaps);
# MAGIC * **domains**: distinct values (IDs grow with `scale`, codes stay fixed) and rows-per-value skew of every key;
# MAGIC * **dependencies**: code → description pairs, derived month / day columns, composite keys;
# MAGIC * **literals**: every value the SQL filters on still has rows;
# MAGIC * **workload columns**: null rates, value mix, quantiles, date span and month / weekday mix, distinct counts,
# MAGIC   and the rows a self-join produces per input row;
# MAGIC * **queries** (optional, `run_queries`): run chosen statements on source and target and compare row counts.
# MAGIC   The workload's queries are heavy; start with a few, e.g. `q021,q062`.
# MAGIC
# MAGIC Status: **PASS** within tolerance, **WARN** worth a look, **FAIL** needs fixing.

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

from synth import generate, sqlparse_util, validate  # noqa: E402
from synth.nb import param, show  # noqa: E402

_dbutils = globals().get("dbutils")
_display = globals().get("display")

CONFIG_PATH = param(_dbutils, "config_path", os.path.join(BASE, "configs", "config.yaml"))
QUERIES_PATH = param(_dbutils, "queries_path", os.path.join(BASE, "queries"), "queries_path (.sql file or folder)")
RUN_QUERIES = param(_dbutils, "run_queries", "none", "run_queries (none | all | q021,q062,...)")
ONLY = [t for t in param(_dbutils, "only", "", "only (comma list of tables; empty = every generated table)").split(",") if t.strip()]
FAIL_ON_FAIL = param(_dbutils, "fail_on_fail", "no", "fail_on_fail (yes: fail the run on any FAIL, e.g. in a job)").lower() \
    in ("1", "true", "yes", "y", "on")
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
source_profiles = validate.load_profiles(validate.profiles_file(cfg, CONFIG_PATH))
sql_sources = sqlparse_util.read_sql(QUERIES_PATH) if os.path.exists(QUERIES_PATH) else None

# COMMAND ----------

checks, query_results = validate.validate(session, cfg, source_profiles, sql_sources, run_queries=RUN_QUERIES, log=log,
                                         only=ONLY)
print(validate.summary(checks))

# COMMAND ----------

# MAGIC %md
# MAGIC ## All checks

# COMMAND ----------

show(session, checks, _display)

# COMMAND ----------

failed = [c for c in checks if c["status"] == "FAIL"]
assert not (FAIL_ON_FAIL and failed), f"{len(failed)} check(s) failed; see the table above"
