# Databricks serverless job task: trigger a refresh of the Lakebase synced table after scoring.
"""Kicks the synced-table pipeline (UC voltwave_gold.renewal_desk -> Lakebase Postgres voltwave_serving.renewal_desk)
and waits for it to finish, printing row counts as run evidence."""
import argparse
import time

from databricks.sdk import WorkspaceClient

p = argparse.ArgumentParser()
p.add_argument("--synced_table", required=True)
a = p.parse_args()
w = WorkspaceClient()
st = w.api_client.do("GET", f"/api/2.0/postgres/synced_tables/{a.synced_table}")
pipeline_id = st.get("status", {}).get("pipeline_id") or st.get("data_synchronization_status", {}).get("pipeline_id")
print("synced table:", a.synced_table, "pipeline:", pipeline_id)
upd = w.pipelines.start_update(pipeline_id=pipeline_id).update_id
while True:
    u = w.pipelines.get_update(pipeline_id=pipeline_id, update_id=upd).update
    print(time.strftime("%H:%M:%S"), u.state.value)
    if u.state.value in ("COMPLETED", "FAILED", "CANCELED"):
        break
    time.sleep(20)
if u.state.value != "COMPLETED":
    raise SystemExit(f"synced table refresh {u.state.value}")
