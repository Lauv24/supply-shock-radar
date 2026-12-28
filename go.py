"""python go.py 01_fetch release=202501   -> sends all notebooks, starts one, prints its run id and result"""
import sys
from pathlib import Path
from connect import client
from remote import push, run
w = client()
targets = {p.stem: push(w, p) for p in sorted((Path(__file__).parent / "notebooks").glob("*.py"))}
run(w, targets[sys.argv[1]], dict(a.split("=", 1) for a in sys.argv[2:]), wait=int(__import__("os").environ.get("WAIT","25")))
