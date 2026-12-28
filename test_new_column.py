"""python test_new_column.py -> a small job checks that a file with a new column is loaded properly, then the job is removed"""
import time
from pathlib import Path
from databricks.sdk.service import jobs
from connect import client
from remote import push

w = client()
for name in ("common", "11_test_new_column"):
    path = push(w, Path(__file__).parent / "notebooks" / f"{name}.py")
PARTS = ["first", "new_column", "again", "check"]
tasks = [jobs.Task(task_key=p, notebook_task=jobs.NotebookTask(notebook_path=path, base_parameters={"part": p}), max_retries=2 if p == "new_column" else 0,
                   depends_on=[jobs.TaskDependency(task_key=PARTS[i - 1])] if i else None) for i, p in enumerate(PARTS)]
job = w.jobs.create(name="test-new-column", tasks=tasks).job_id
try:
    run_id = w.jobs.run_now(job).run_id
    while (run := w.jobs.get_run(run_id)).state.life_cycle_state.value not in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
        time.sleep(5)
    for t in sorted(run.tasks, key=lambda t: t.start_time or 0):
        out = w.jobs.get_run_output(t.run_id)
        print(t.task_key, "try", (t.attempt_number or 0) + 1, t.state.result_state, (out.notebook_output.result if out.notebook_output else "") or (out.error or "")[:200])
finally:
    w.jobs.delete(job)
