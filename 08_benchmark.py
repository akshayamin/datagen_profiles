# Databricks notebook source
# MAGIC %md
# MAGIC # 8 · Benchmark: run a folder of queries on a SQL warehouse, one after another
# MAGIC One query at a time, no result cache. Each query gets a unique comment, so the
# MAGIC result cache can't answer it. Tables are unqualified in the SQL and resolve to `catalog`.`schema`. At the end the
# MAGIC per-query metrics (bytes read, rows, duration, spill...) are pulled from query history, the same fields as a
# MAGIC query-history export, and saved as JSON in `results/`. Read-only on the tables.

# COMMAND ----------

import glob, json, os, time, uuid
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import Disposition, Format, QueryFilter, StatementState

dbutils.widgets.text("warehouse_id", "")  # noqa: F821
dbutils.widgets.text("catalog", "")  # noqa: F821
dbutils.widgets.text("schema", "")  # noqa: F821
dbutils.widgets.text("queries_dir", "queries")  # noqa: F821
dbutils.widgets.text("only", "", "only (comma list, e.g. q024,q064; empty = all)")  # noqa: F821
dbutils.widgets.text("timeout_s", "3600", "per-query timeout (s)")  # noqa: F821
dbutils.widgets.text("label", "iter01")  # noqa: F821
P = {k: dbutils.widgets.get(k).strip() for k in ("warehouse_id", "catalog", "schema", "queries_dir", "only", "timeout_s", "label")}  # noqa: F821
assert P["warehouse_id"] and P["catalog"] and P["schema"], "set warehouse_id, catalog and schema"
BASE = os.getcwd()
qdir = P["queries_dir"] if P["queries_dir"].startswith("/") else os.path.join(BASE, P["queries_dir"])
files = sorted(glob.glob(os.path.join(qdir, "*.sql")), key=lambda p: os.path.basename(p).lower())
only = {q.strip().lower() for q in P["only"].split(",") if q.strip()}
if only:
    files = [f for f in files if os.path.basename(f)[:-4].lower() in only]
TAG = f"{P['label']}-{uuid.uuid4().hex[:8]}"
w = WorkspaceClient()
print(f"{len(files)} queries on warehouse {P['warehouse_id']}, {P['catalog']}.{P['schema']}, tag {TAG}", flush=True)

# COMMAND ----------

TERMINAL = {StatementState.SUCCEEDED, StatementState.FAILED, StatementState.CANCELED, StatementState.CLOSED}
runs, t_all = [], time.time()
for f in files:
    q = os.path.basename(f)[:-4].lower()
    sql = open(f).read().strip().rstrip(";")
    text = f"/* bench {TAG} {q} */\n{sql}"
    t0 = time.time()
    r = w.statement_execution.execute_statement(statement=text, warehouse_id=P["warehouse_id"], catalog=P["catalog"],
                                                schema=P["schema"], wait_timeout="0s",
                                                disposition=Disposition.EXTERNAL_LINKS, format=Format.ARROW_STREAM)
    sid, state, err = r.statement_id, r.status.state, None
    while state not in TERMINAL:
        if time.time() - t0 > int(P["timeout_s"]):
            w.statement_execution.cancel_execution(sid)
            err = f"timeout after {P['timeout_s']}s"
            break
        time.sleep(2 if time.time() - t0 < 60 else 10)
        s = w.statement_execution.get_statement(sid)
        state = s.status.state
        if s.status.error:
            err = s.status.error.message
    secs = time.time() - t0
    runs.append({"q": q, "statement_id": sid, "state": str(state).split(".")[-1], "client_secs": round(secs, 1), "error": err})
    print(f"{time.strftime('%H:%M:%S')} {q} {runs[-1]['state']:9s} {secs:8.1f}s  (total {time.time() - t_all:,.0f}s)"
          + (f"  {err[:150]}" if err else ""), flush=True)

# COMMAND ----------

# save the statement ids first, then add per-query metrics from query history (may lag behind the statements)
out_dir = os.path.join(BASE, "results")
os.makedirs(out_dir, exist_ok=True)
out = os.path.join(out_dir, f"bench_{TAG}.json")
json.dump({"tag": TAG, "params": P, "runs": runs}, open(out, "w"), indent=1, default=str)
hist = {}
try:
    time.sleep(60)
    ids = [r["statement_id"] for r in runs]
    for i in range(0, len(ids), 50):
        for h in w.query_history.list(filter_by=QueryFilter(statement_ids=ids[i:i + 50]), include_metrics=True, max_results=100):
            hist[h.query_id] = h.as_dict()
    for r in runs:
        h = hist.get(r["statement_id"], {})
        r.update({"duration_ms": h.get("duration"), "rows_produced": h.get("rows_produced"), "metrics": h.get("metrics")})
    json.dump({"tag": TAG, "params": P, "runs": runs}, open(out, "w"), indent=1, default=str)
except Exception as e:  # noqa: BLE001 - the statement ids are saved; metrics can be fetched later
    print(f"query history fetch failed ({e}); statement ids saved in {out}")
ok = sum(r["state"] == "SUCCEEDED" for r in runs)
print(f"{ok}/{len(runs)} succeeded, {time.time() - t_all:,.0f}s in total; metrics for {len(hist)} queries -> {out}")
dbutils.notebook.exit(json.dumps({"tag": TAG, "file": out, "succeeded": ok, "queries": len(runs)}))  # noqa: F821
