# Databricks notebook source
# MAGIC %md
# MAGIC # 6 · Watch a task of another job run (for email alerts)
# MAGIC Waits until task `task_key` of run `run_id` finishes. Succeeds if that task succeeded, fails otherwise (including
# MAGIC when the run ended without running it), so this task's email notifications report the milestone. Read-only.

# COMMAND ----------

import time
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("run_id", "")  # noqa: F821
dbutils.widgets.text("task_key", "", "task_key (empty = the whole run)")  # noqa: F821
RUN, KEY = int(dbutils.widgets.get("run_id")), dbutils.widgets.get("task_key").strip()  # noqa: F821
w = WorkspaceClient()
TERMINAL = {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}
while True:
    run = w.jobs.get_run(RUN)
    state = run.state.life_cycle_state.value if run.state and run.state.life_cycle_state else ""
    if KEY:
        task = next((t for t in run.tasks or [] if t.task_key == KEY), None)
        assert task is not None, f"run {RUN} has no task {KEY}"
        ts = task.state
        life = ts.life_cycle_state.value if ts and ts.life_cycle_state else ""
        result = ts.result_state.value if ts and ts.result_state else ""
        if life in TERMINAL or (state in TERMINAL and life not in ("RUNNING", "PENDING", "QUEUED")):
            print(f"{time.strftime('%H:%M:%S')} {KEY}: {life} {result}")
            assert result == "SUCCESS", f"{KEY} ended {life} {result or '(not run)'}: see {run.run_page_url}"
            break
    elif state in TERMINAL:
        result = run.state.result_state.value if run.state.result_state else ""
        print(f"{time.strftime('%H:%M:%S')} run: {state} {result}")
        assert result == "SUCCESS", f"run ended {state} {result}: see {run.run_page_url}"
        break
    time.sleep(60)
