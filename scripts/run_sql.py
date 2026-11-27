#!/usr/bin/env python3
"""Run a '-- @@'-separated SQL file on the SQL warehouse via the Databricks CLI and print every
statement with its result (used to capture readable run evidence into run_evidence/*.log)."""
import os
import subprocess
import sys

PROFILE = os.environ.get("DATABRICKS_PROFILE", "fevm-im-1")
path = sys.argv[1]
text = open(path).read()
for i, stmt in enumerate([s.strip() for s in text.split("-- @@") if s.strip()], 1):
    body = "\n".join(l for l in stmt.splitlines() if not l.strip().startswith("--")).strip()
    if not body:
        continue
    print(f"\n### [{i}] {body.splitlines()[0][:140]}")
    r = subprocess.run(["databricks", "experimental", "aitools", "tools", "query", "--profile", PROFILE, "-o", "csv"],
                       input=body, capture_output=True, text=True)
    out = (r.stdout or "").strip()
    print(out if out else "OK")
    if r.returncode != 0:
        print("ERROR:", r.stderr.strip()[:800])
