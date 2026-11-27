# Databricks serverless job task (spark_python_task)
"""
Deploy (or update) a Model Serving endpoint for the @champion lease-renewal-risk model and
smoke-test it with a real feature row. The Renewal Desk app calls this endpoint to re-score a
customer live when an agent changes a what-if input (e.g. "switch them to the smart EV tariff").
Scale-to-zero, Small workload: cost only while in use.
"""
import argparse
import json
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import EndpointCoreConfigInput, ServedEntityInput

p = argparse.ArgumentParser()
p.add_argument("--catalog", required=True)
p.add_argument("--endpoint", default="voltwave-renewal-risk")
args = p.parse_args()
MODEL = f"{args.catalog}.voltwave_gold.lease_renewal_risk"

w = WorkspaceClient()
version = w.model_versions.get_by_alias(MODEL, "champion").version
entity = ServedEntityInput(entity_name=MODEL, entity_version=str(version), workload_size="Small",
                           scale_to_zero_enabled=True, name="champion")
existing = {e.name for e in w.serving_endpoints.list()}
if args.endpoint in existing:
    print(f"Updating endpoint {args.endpoint} -> {MODEL} v{version}")
    w.serving_endpoints.update_config_and_wait(name=args.endpoint, served_entities=[entity])
else:
    print(f"Creating endpoint {args.endpoint} -> {MODEL} v{version}")
    w.serving_endpoints.create_and_wait(name=args.endpoint, config=EndpointCoreConfigInput(name=args.endpoint, served_entities=[entity]))

ep = w.serving_endpoints.get(args.endpoint)
print("endpoint state:", ep.state.ready, ep.state.config_update)

# smoke test with a real active-lease feature row (what-if: same customer on / off the smart tariff)
from pyspark.sql import SparkSession  # noqa: E402

spark = SparkSession.builder.getOrCreate()
cols = ["monthly_cost_gbp", "term_months", "tenure_days", "sessions_90d", "public_sessions_90d", "public_share_90d",
        "kwh_90d", "public_spend_gbp_90d", "off_peak_share_90d", "app_opens_90d", "competitor_checks_90d",
        "complaints_90d", "renewal_offer_views_90d", "chats_90d", "negative_chats_90d", "off_street_parking",
        "is_energy_customer", "on_smart_ev_tariff", "region", "age_band", "vehicle_model", "tariff_code"]
row = (spark.table(f"{args.catalog}.voltwave_gold.lease_features")
       .where("status='active' AND NOT on_smart_ev_tariff AND public_share_90d > 0.5 AND days_to_lease_end < 180")
       .orderBy("lease_id").limit(1).toPandas())
rec = row[cols].iloc[0].to_dict()
rec = {k: (float(v) if k in cols[:15] else v) for k, v in rec.items()}
for b in ["off_street_parking", "is_energy_customer", "on_smart_ev_tariff"]:
    rec[b] = int(rec[b])
what_if = dict(rec, on_smart_ev_tariff=1, is_energy_customer=1, tariff_code="voltwave_ev_smart")
for attempt in range(10):
    try:
        resp = w.serving_endpoints.query(name=args.endpoint, dataframe_records=[rec, what_if])
        break
    except Exception as e:  # endpoint may still be warming from zero
        print("query retry", attempt, str(e)[:120])
        time.sleep(30)
preds = [p_[1] if isinstance(p_, list) else p_ for p_ in resp.predictions]
print(f"=== LIVE ENDPOINT SMOKE TEST ({args.endpoint}, model v{version}) for lease {row.lease_id.iloc[0]} ===")
print(f"as-is risk (no smart tariff): {preds[0]:.3f}")
print(f"what-if risk (smart EV tariff bundle): {preds[1]:.3f}")
print(json.dumps({"request_features": {k: (float(v) if isinstance(v, (int, float)) else v) for k, v in rec.items()},
                  "predictions": preds}, default=str))
