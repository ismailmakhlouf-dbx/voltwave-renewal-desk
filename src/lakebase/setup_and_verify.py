#!/usr/bin/env python3
"""Lakebase setup + evidence: grant the app service principal read access to the synced serving table,
then verify row counts and point-lookup latency from Postgres (run as the project owner).
Usage: uv run --with databricks-sdk --with 'psycopg[binary]' python src/lakebase/setup_and_verify.py <app_sp_client_id>"""
import sys
import time

import psycopg
from databricks.sdk import WorkspaceClient

SP = sys.argv[1]
w = WorkspaceClient(profile="fevm-im-1")
EP = "projects/voltwave-renewals/branches/production/endpoints/primary"
host = w.postgres.get_endpoint(name=EP).status.hosts.host
token = w.postgres.generate_database_credential(endpoint=EP).token
me = w.current_user.me().user_name
conn = psycopg.connect(host=host, dbname="databricks_postgres", user=me, password=token, sslmode="require", autocommit=True)
cur = conn.cursor()
cur.execute("SELECT rolname FROM pg_roles WHERE rolname = %s", [SP])
print("app SP postgres role present:", bool(cur.fetchone()))
for stmt in ['GRANT USAGE ON SCHEMA voltwave_serving TO "{sp}"',
             'GRANT SELECT ON ALL TABLES IN SCHEMA voltwave_serving TO "{sp}"',
             'ALTER DEFAULT PRIVILEGES IN SCHEMA voltwave_serving GRANT SELECT ON TABLES TO "{sp}"']:
    cur.execute(stmt.format(sp=SP))
    print("OK:", stmt.format(sp=SP))
cur.execute("CREATE INDEX IF NOT EXISTS renewal_desk_risk_idx ON voltwave_serving.renewal_desk (risk_band, days_to_lease_end, risk_score DESC)")
print("OK: index renewal_desk_risk_idx (queue query)")
cur.execute("SELECT count(*), count(draft_message), round(avg(risk_score)::numeric, 3) FROM voltwave_serving.renewal_desk")
print("=== LAKEBASE voltwave_serving.renewal_desk === rows, with_ai_draft, avg_risk:", cur.fetchone())
cur.execute("SELECT lease_id FROM voltwave_serving.renewal_desk ORDER BY risk_score DESC LIMIT 50")
ids = [r[0] for r in cur.fetchall()]
lat = []
for lid in ids:
    t0 = time.perf_counter()
    cur.execute("SELECT lease_id, risk_score, risk_band, next_best_action, draft_message FROM voltwave_serving.renewal_desk WHERE lease_id = %s", [lid])
    cur.fetchone()
    lat.append((time.perf_counter() - t0) * 1000)
lat.sort()
print(f"point lookups by lease_id (n=50, from laptop over internet): p50={lat[24]:.1f} ms  p95={lat[47]:.1f} ms")
t0 = time.perf_counter()
cur.execute("""SELECT lease_id, region, risk_score FROM voltwave_serving.renewal_desk
               WHERE days_to_lease_end <= 180 AND risk_band = ANY(%s) ORDER BY risk_score DESC LIMIT 200""", [["critical", "high"]])
n = len(cur.fetchall())
print(f"renewal queue query (200 rows): {(time.perf_counter() - t0) * 1000:.1f} ms, rows={n}")
cur.execute("SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema IN ('voltwave_serving','app') ORDER BY 1,2")
print("postgres tables:", cur.fetchall())
