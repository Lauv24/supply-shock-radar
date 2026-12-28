"""python start.py 05_checks 06_backtest -> starts notebooks side by side, prints run ids, does not wait"""
import sys
from pathlib import Path
from databricks.sdk.service import jobs
from connect import client
from remote import push
w = client()
for a in sys.argv[1:]:
    name, *params = a.split(",")
    t = push(w, Path(__file__).parent / "notebooks" / f"{name}.py")
    r = w.jobs.submit(run_name=name, tasks=[jobs.SubmitTask(task_key="run", notebook_task=jobs.NotebookTask(notebook_path=t, base_parameters=dict(p.split("=") for p in params)))])
    print(a, r.run_id)
