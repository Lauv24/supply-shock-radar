"""Creates (or updates) one Databricks job that runs the whole pipeline: fetch, bronze, silver, gold, checks, governance.
python make_job.py            -> only creates or updates the job
python make_job.py run 202601 -> also starts it for that data release"""
import sys
from pathlib import Path
from databricks.sdk.service import jobs
from connect import client
from remote import push

NAME = "supply-shock-radar"
STEPS = ["01_fetch", "02_bronze", "03_silver", "04_gold", "05_checks", "10_governance"]
RETRIES = {"01_fetch": 1, "02_bronze": 2}  # bronze stops once when a file has a new column, then goes on
w = client()
paths = {p.stem: push(w, p) for p in sorted((Path(__file__).parent / "notebooks").glob("*.py"))}
tasks = [jobs.Task(task_key=s, notebook_task=jobs.NotebookTask(notebook_path=paths[s]), max_retries=RETRIES.get(s, 0),
                   depends_on=[jobs.TaskDependency(task_key=STEPS[i - 1])] if i else None) for i, s in enumerate(STEPS)]
settings = dict(name=NAME, tasks=tasks, max_concurrent_runs=1, parameters=[jobs.JobParameterDefinition(name="release", default="202601")])
found = next(iter(w.jobs.list(name=NAME)), None)
if found:
    w.jobs.reset(found.job_id, jobs.JobSettings(**settings)); job_id = found.job_id
else:
    job_id = w.jobs.create(**settings).job_id
print("job", job_id, [t.task_key for t in w.jobs.get(job_id).settings.tasks])
if sys.argv[1:2] == ["run"]:
    print("run id", w.jobs.run_now(job_id, job_parameters={"release": sys.argv[2]}).run_id)
