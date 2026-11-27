# Databricks serverless job task (spark_python_task)
"""
Train, evaluate and register the Voltwave lease-renewal-risk model.

- Training data: voltwave_gold.lease_features where label_churned IS NOT NULL (ended leases).
- Out-of-time validation: leases that ended in the most recent 120 days are held out, so the
  metric reflects "train on the past, predict the future" (what the business will actually do).
- Baseline: the rule the retention team uses today (public charging heavy OR a logged complaint).
- Model: scikit-learn HistGradientBoostingClassifier in a preprocessing Pipeline, logged with MLflow
  and registered to Unity Catalog with alias @champion.
ALL DATA IS SYNTHETIC.
"""
import argparse
import json

import mlflow
import numpy as np
import pandas as pd
from mlflow.models import infer_signature
from pyspark.sql import SparkSession
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.inspection import permutation_importance
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

p = argparse.ArgumentParser()
p.add_argument("--catalog", required=True)
args = p.parse_args()
CAT = args.catalog
MODEL_NAME = f"{CAT}.voltwave_gold.lease_renewal_risk"

NUMERIC = ["monthly_cost_gbp", "term_months", "tenure_days", "sessions_90d", "public_sessions_90d",
           "public_share_90d", "kwh_90d", "public_spend_gbp_90d", "off_peak_share_90d", "app_opens_90d",
           "competitor_checks_90d", "complaints_90d", "renewal_offer_views_90d", "chats_90d", "negative_chats_90d"]
BOOLEAN = ["off_street_parking", "is_energy_customer", "on_smart_ev_tariff"]
CATEGORICAL = ["region", "age_band", "vehicle_model", "tariff_code"]
FEATURES = NUMERIC + BOOLEAN + CATEGORICAL

spark = SparkSession.builder.getOrCreate()
df = spark.table(f"{CAT}.voltwave_gold.lease_features").where("label_churned IS NOT NULL") \
    .select("lease_id", "end_date", "label_churned", *FEATURES).toPandas()
for b in BOOLEAN:
    df[b] = df[b].astype(int)
df[NUMERIC] = df[NUMERIC].astype(float)  # Delta DECIMAL -> float64
df["end_date"] = pd.to_datetime(df["end_date"])
cutoff = df["end_date"].max() - pd.Timedelta(days=120)
train, test = df[df.end_date <= cutoff], df[df.end_date > cutoff]
print(f"Historical leases: {len(df):,}  churn rate {df.label_churned.mean():.3f}")
print(f"Out-of-time split at {cutoff.date()}: train={len(train):,} test={len(test):,}")

pre = ColumnTransformer([("cat", OneHotEncoder(handle_unknown="ignore", sparse_output=False), CATEGORICAL)],
                        remainder="passthrough")
model = Pipeline([("pre", pre),
                  ("clf", HistGradientBoostingClassifier(max_iter=300, learning_rate=0.06, max_leaf_nodes=31,
                                                         l2_regularization=1.0, random_state=42))])


def top_decile_lift(y, s):
    order = np.argsort(-s)
    k = max(1, len(y) // 10)
    return y[order[:k]].mean() / y.mean()


def capture_at(y, s, frac):
    order = np.argsort(-s)
    k = int(len(y) * frac)
    return y[order[:k]].sum() / y.sum()


mlflow.set_registry_uri("databricks-uc")
user = spark.sql("SELECT current_user() u").first().u
mlflow.set_experiment(f"/Users/{user}/voltwave_lease_renewal_risk")
with mlflow.start_run(run_name="hgb_out_of_time") as run:
    model.fit(train[FEATURES], train.label_churned)
    s = model.predict_proba(test[FEATURES])[:, 1]
    y = test.label_churned.values
    base = ((test.public_share_90d > 0.5) | (test.complaints_90d > 0)).astype(float).values  # today's rule
    m = {
        "test_auc": roc_auc_score(y, s), "test_pr_auc": average_precision_score(y, s),
        "test_top_decile_lift": top_decile_lift(y, s), "test_churn_captured_top20pct": capture_at(y, s, 0.2),
        "baseline_rule_auc": roc_auc_score(y, base),
        "baseline_rule_flag_rate": base.mean(),
        "baseline_rule_precision": y[base == 1].mean(), "baseline_rule_recall": y[base == 1].sum() / y.sum(),
        "test_base_churn_rate": y.mean(),
    }
    # same flag budget as the rule -> how many more churners does the model find?
    k = int(base.sum())
    m["model_recall_at_rule_budget"] = y[np.argsort(-s)[:k]].sum() / y.sum()
    m["model_precision_at_rule_budget"] = y[np.argsort(-s)[:k]].mean()
    mlflow.log_params({"model": "HistGradientBoostingClassifier", "max_iter": 300, "learning_rate": 0.06,
                       "features": len(FEATURES), "oot_cutoff": str(cutoff.date())})
    mlflow.log_metrics(m)
    pi = permutation_importance(model, test[FEATURES], y, n_repeats=3, random_state=0, scoring="roc_auc", n_jobs=1)
    imp = pd.Series(pi.importances_mean, index=FEATURES).sort_values(ascending=False)
    mlflow.log_dict(imp.round(4).to_dict(), "permutation_importance.json")
    sig = infer_signature(train[FEATURES].head(50), model.predict_proba(train[FEATURES].head(50)))
    info = mlflow.sklearn.log_model(model, name="model", signature=sig, input_example=train[FEATURES].head(3),
                                    registered_model_name=MODEL_NAME, pyfunc_predict_fn="predict_proba")

client = mlflow.MlflowClient()
version = max(int(v.version) for v in client.search_model_versions(f"name='{MODEL_NAME}'"))
client.set_registered_model_alias(MODEL_NAME, "champion", version)
client.update_registered_model(MODEL_NAME, description=(
    "Probability that an active Voltwave EV lease will NOT renew at end of term. Trained on synthetic "
    "historical leases with out-of-time validation. Input: voltwave_gold.lease_features columns."))

print("=== MODEL EVALUATION (out-of-time hold-out) ===")
for k_, v in m.items():
    print(f"{k_:36s} {v:.4f}")
print("=== TOP FEATURES (permutation importance, AUC drop) ===")
print(imp.head(10).round(4).to_string())
print(f"=== REGISTERED {MODEL_NAME} version {version} alias @champion (run {run.info.run_id}) ===")
print(json.dumps({"model_name": MODEL_NAME, "version": version, "run_id": run.info.run_id}))
