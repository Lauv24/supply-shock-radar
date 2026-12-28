"""python sql.py "SELECT ..."  -> runs SQL on Databricks and prints the rows"""
import sys, time
from connect import client
w = client()
wh = next(iter(w.warehouses.list())).id
for q in sys.argv[1:]:
    r = w.statement_execution.execute_statement(q, wh, wait_timeout="50s")
    print(r.status.state.value, r.status.error.message[:600] if r.status.error else "")
    if r.result and r.result.data_array:
        print(" | ".join(c.name for c in r.manifest.schema.columns))
        for row in r.result.data_array[:60]: print(" | ".join(str(x) for x in row))
