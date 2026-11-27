# Databricks serverless job task (spark_python_task)
"""
Batch-score active leases with the @champion model, attach explainable reason codes and a
next-best-action, then use Gen AI (ai_query on a Foundation Model endpoint) to draft a
personalised retention message for the highest-risk renewals. Publishes:

  voltwave_gold.renewal_risk_scores   every active lease, score + band + reasons + NBA
  voltwave_gold.retention_offers      Gen AI drafted message for top-N at-risk renewals (<=180 days)
  voltwave_gold.renewal_desk          serving table for the app (synced to Lakebase), PK lease_id
ALL DATA IS SYNTHETIC.
"""
import argparse

import mlflow
import numpy as np
import pandas as pd
from pyspark.sql import SparkSession

p = argparse.ArgumentParser()
p.add_argument("--catalog", required=True)
p.add_argument("--llm_endpoint", default="databricks-claude-haiku-4-5")
p.add_argument("--genai_top_n", type=int, default=500)
args = p.parse_args()
CAT, G = args.catalog, f"{args.catalog}.voltwave_gold"

# feature contract - must match src/ml/train_register.py
NUMERIC = ["monthly_cost_gbp", "term_months", "tenure_days", "sessions_90d", "public_sessions_90d",
           "public_share_90d", "kwh_90d", "public_spend_gbp_90d", "off_peak_share_90d", "app_opens_90d",
           "competitor_checks_90d", "complaints_90d", "renewal_offer_views_90d", "chats_90d", "negative_chats_90d"]
BOOLEAN = ["off_street_parking", "is_energy_customer", "on_smart_ev_tariff"]
CATEGORICAL = ["region", "age_band", "vehicle_model", "tariff_code"]
FEATURES = NUMERIC + BOOLEAN + CATEGORICAL

spark = SparkSession.builder.getOrCreate()
mlflow.set_registry_uri("databricks-uc")
model = mlflow.sklearn.load_model(f"models:/{G}.lease_renewal_risk@champion")
mv = mlflow.MlflowClient().get_model_version_by_alias(f"{G}.lease_renewal_risk", "champion").version

act = spark.table(f"{G}.lease_features").where("status = 'active'").toPandas()
X = act[FEATURES].copy()
for b in BOOLEAN:
    X[b] = X[b].astype(int)
X[NUMERIC] = X[NUMERIC].astype(float)
act["risk_score"] = np.round(model.predict_proba(X)[:, 1], 4)
act["risk_band"] = pd.cut(act.risk_score, [-1, 0.25, 0.5, 0.7, 2], labels=["low", "medium", "high", "critical"]).astype(str)


def reasons(r):
    out = []
    if not r.on_smart_ev_tariff:
        out.append("not on smart EV tariff")
    if r.public_share_90d > 0.45:
        out.append(f"{r.public_share_90d:.0%} of charging is public (GBP {r.public_spend_gbp_90d:.0f} in 90d)")
    if r.competitor_checks_90d > 0:
        out.append(f"{int(r.competitor_checks_90d)} competitor price checks")
    if r.complaints_90d > 0 or r.negative_chats_90d > 0:
        out.append("recent complaint / negative support chat" + (f" ({r.last_complaint_reason})" if r.last_complaint_reason else ""))
    if r.monthly_cost_gbp > 480:
        out.append(f"high monthly cost (GBP {r.monthly_cost_gbp:.0f})")
    if r.app_opens_90d < 3:
        out.append("low app engagement")
    return "; ".join(out[:3]) or "no strong risk signals"


def nba(r):
    if r.complaints_90d > 0 or r.negative_chats_90d > 0:
        return "service_recovery_call"
    if not r.on_smart_ev_tariff and r.off_street_parking:
        return "smart_ev_tariff_bundle"
    if r.public_share_90d > 0.45:
        return "public_charging_credit"
    if r.competitor_checks_90d > 0:
        return "loyalty_price_match"
    return "standard_renewal_offer"


act["top_reasons"] = act.apply(reasons, axis=1)
act["next_best_action"] = act.apply(nba, axis=1)
act["model_version"] = str(mv)
act["scored_at"] = pd.Timestamp.utcnow().tz_localize(None)
cols = ["lease_id", "customer_id", "region", "vehicle_model", "monthly_cost_gbp", "end_date", "days_to_lease_end",
        "on_smart_ev_tariff", "public_share_90d", "public_spend_gbp_90d", "competitor_checks_90d", "complaints_90d",
        "negative_chats_90d", "last_complaint_reason", "marketing_consent",
        "risk_score", "risk_band", "top_reasons", "next_best_action", "model_version", "scored_at"]
(spark.createDataFrame(act[cols]).write.mode("overwrite").option("overwriteSchema", "true")
 .saveAsTable(f"{G}.renewal_risk_scores"))
spark.sql(f"COMMENT ON TABLE {G}.renewal_risk_scores IS 'Lease renewal risk for every active lease from model "
          f"lease_renewal_risk v{mv} (synthetic). risk_score = P(not renewing).'")
print(f"Scored {len(act):,} active leases with model v{mv}")
print(act.groupby("risk_band").agg(leases=("lease_id", "count"), avg_score=("risk_score", "mean")).round(3).to_string())

# ---------------------------------------------------------------- Gen AI retention offers
prompt = ("You are a retention specialist at Voltwave Energy & EV Leasing (a fictional UK company). "
          "Write a short, warm, specific renewal message (max 90 words, British English, no emojis, "
          "no invented discounts beyond the action given) to the customer. Lease vehicle: ' || vehicle_model || "
          "'. Lease ends in ' || days_to_lease_end || ' days. Why they might leave: ' || top_reasons || "
          "'. Recommended action: ' || next_best_action || '. Sign off as The Voltwave Renewals Team.")
spark.sql(f"""
CREATE OR REPLACE TABLE {G}.retention_offers AS
WITH top AS (
  SELECT * FROM {G}.renewal_risk_scores
  WHERE days_to_lease_end BETWEEN 0 AND 180 AND marketing_consent
  ORDER BY risk_score DESC LIMIT {args.genai_top_n}
)
SELECT lease_id, customer_id, risk_score, next_best_action, top_reasons,
       ai_query('{args.llm_endpoint}', '{prompt}') AS draft_message,
       '{args.llm_endpoint}' AS llm_endpoint, current_timestamp() AS generated_at
FROM top
""")
spark.sql(f"COMMENT ON TABLE {G}.retention_offers IS 'Gen AI (ai_query) drafted retention messages for the "
          f"top {args.genai_top_n} at-risk consented renewals in the next 180 days (synthetic). Human approves in the app.'")
n_off = spark.table(f"{G}.retention_offers").count()
print(f"Gen AI drafted {n_off} retention messages with {args.llm_endpoint}. Samples:")
for r in spark.table(f"{G}.retention_offers").orderBy("risk_score", ascending=False).limit(3).collect():
    print(f"--- {r.lease_id} risk={r.risk_score} action={r.next_best_action}\n{r.draft_message}\n")

# ---------------------------------------------------------------- serving table for Lakebase / app
spark.sql(f"""
CREATE OR REPLACE TABLE {G}.renewal_desk
TBLPROPERTIES (delta.enableChangeDataFeed = true)
COMMENT 'Serving table for the Renewal Desk app (synced to Lakebase). Active leases ending within 365 days (synthetic).'
AS SELECT f.*, s.risk_score, s.risk_band, s.top_reasons, s.next_best_action, o.draft_message, s.model_version, s.scored_at
   FROM {G}.renewal_risk_scores s
   JOIN {G}.lease_features f USING (lease_id)
   LEFT JOIN {G}.retention_offers o USING (lease_id)
   WHERE f.status = 'active' AND f.days_to_lease_end BETWEEN 0 AND 365
""")
spark.sql(f"ALTER TABLE {G}.renewal_desk ALTER COLUMN lease_id SET NOT NULL")
spark.sql(f"ALTER TABLE {G}.renewal_desk ADD CONSTRAINT renewal_desk_pk PRIMARY KEY (lease_id)")
print("renewal_desk rows:", spark.table(f"{G}.renewal_desk").count())
