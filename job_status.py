"""python job_status.py RUN_ID -> state and output of each step"""
import sys
from connect import client
w = client(); r = w.jobs.get_run(int(sys.argv[1]))
for t in r.tasks:
    s = t.state; print("==", t.task_key, s.life_cycle_state.value, s.result_state.value if s.result_state else "")
    if s.result_state:
        o = w.jobs.get_run_output(t.run_id)
        if o.notebook_output and o.notebook_output.result: print(o.notebook_output.result)
        if o.error: print(o.error, (o.error_trace or "")[-1200:])
