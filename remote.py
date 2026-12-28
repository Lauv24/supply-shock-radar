"""Send a notebook to Databricks and run it there: python remote.py file.py [name=value ...]"""
import base64, sys, time
from pathlib import Path
from databricks.sdk.service import jobs, workspace
from connect import client

FOLDER = "/Workspace/Users/{user}/supply-shock-radar"


def push(w, path):
    folder = FOLDER.format(user=w.current_user.me().user_name)
    w.workspace.mkdirs(folder)
    target = f"{folder}/{Path(path).stem}"
    w.workspace.import_(target, content=base64.b64encode(Path(path).read_bytes()).decode(), format=workspace.ImportFormat.SOURCE, language=workspace.Language.PYTHON, overwrite=True)
    return target


def run(w, target, params=None, wait=95):
    r = w.jobs.submit(run_name=target.rsplit("/", 1)[-1], tasks=[jobs.SubmitTask(task_key="run", notebook_task=jobs.NotebookTask(notebook_path=target, base_parameters=params or {}))])
    print("run id", r.run_id, flush=True)
    return show(w, r.run_id, wait)


def show(w, run_id, wait=95):
    end = time.time() + wait
    while True:
        info = w.jobs.get_run(run_id)
        state = info.state
        if state.life_cycle_state.value in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR") or time.time() > end:
            break
        time.sleep(4)
    print(state.life_cycle_state.value, state.result_state and state.result_state.value, state.state_message or "")
    if state.result_state:
        out = w.jobs.get_run_output(info.tasks[0].run_id)
        if out.notebook_output and out.notebook_output.result:
            print(out.notebook_output.result)
        if out.error:
            print(out.error); print((out.error_trace or "")[-1500:])
    return info


if __name__ == "__main__":
    w = client()
    if sys.argv[1].isdigit():
        show(w, int(sys.argv[1]))
    else:
        run(w, push(w, sys.argv[1]), dict(a.split("=", 1) for a in sys.argv[2:]))
