# Voltwave Renewal Desk - EV lease retention on Databricks

> **All data is synthetic.** Voltwave Energy & EV Leasing is a fictional UK energy supplier that also leases EVs.
> No customer data, records or customer-identifying content is used or committed.

## Business problem

About 3 in 10 Voltwave EV lessees don't renew, and the company finds out when the car comes back. Retention calls
customers from a spreadsheet rule ("high monthly cost + lease ending soon") that misses almost half of leavers, gives
no reason why, and leaves every agent writing their own offer. The signals sit in six systems (CRM, energy billing,
leasing, charger telemetry, app/web engagement, support chat).

## Outcome (synthetic data, every number below is in `evidence/`)

| KPI | Result | Evidence |
|---|---|---|
| Annual lease revenue at risk (high/critical, ending in 180 days) | **GBP 38.6m across 6,569 leases** | `06_genie_agent.log`, `07_orchestration_and_app.log` |
| Churners reached at the **same call budget** as today's rule | **69.3% vs 56.2%** recall; precision **58.8% vs 47.7%** | `03_ml_train_serve_score_genai.log` |
| Model quality, out-of-time test | AUC **0.822** vs rule 0.649; top-decile lift **2.67x** | `03_ml_train_serve_score_genai.log` |
| Biggest lever | churn **9.5%** on smart EV tariff vs **40.6%** without; **97.1%** of at-risk lessees not on it | `02_lakeflow_pipeline.log`, `06_genie_agent.log` |
| Live what-if ("offer the smart-tariff bundle") | risk **0.863 -> 0.362** for the smoke-test lessee | `03_ml_train_serve_score_genai.log` |
| Agent workload | **500** Gen AI retention drafts, human-approved in the app | `03_ml_train_serve_score_genai.log` |
| Operational serving | Lakebase lookups **p50 22 ms / p95 35 ms**; app re-score 247 ms | `05_lakebase_serving.log`, `07_orchestration_and_app.log` |

**Illustrative (assumption, not measured):** at a 25% save rate on reached customers and ~GBP 5,880 average at-risk
annual lease revenue, the 13-point recall gain is worth roughly **GBP 190k per 1,000 would-be churners**.

## End-to-end data journey

```
Raw files (UC Volume) -> Lakeflow SDP bronze (Auto Loader) -> silver (dedupe, DQ expectations, AI Functions)
  -> gold (lease features, customer 360) -> Unity Catalog (tags, PII classification, masking, grants)
  -> ML: renewal-risk model (MLflow, UC registry @champion) -> Model Serving (scale to zero)
  -> Gen AI: ai_query retention drafts -> gold renewal_desk -> Lakebase synced table
  -> Databricks App "Renewal Desk" (queue, what-if, approve -> Lakebase write-back, Ask Genie)
  -> Genie Agent "Voltwave Renewals" over the governed gold tables
Daily Lakeflow Job: land telemetry -> pipeline -> score + Gen AI -> refresh Lakebase
```

| Stage | Code | What it shows |
|---|---|---|
| Synthetic data | `src/00_generate/` (entry `generate_raw_data.py`; `synth_entities.py`, `synth_leases.py`, `synth_leads.py`) | 120k customers, 174k leases, 3.2m charging sessions; duplicates, bad emails, null ids, sensor glitches; anonymous web leads; latent churn drivers |
| Lakeflow ingest | `src/pipeline/transformations/01_bronze.sql`, `02_silver.sql`, `03_gold.sql` | Auto Loader streaming tables, MVs, expectations (9,682 bad kWh rows and 300 null ids dropped), `ai_analyze_sentiment` + `ai_classify` |
| Unity Catalog | `src/governance/uc_governance.sql` | governed tags, PII classification, `mask_contact` + `v_retention_contacts`, least-privilege grants to the app SP |
| ML + serving | `src/ml/train_register.py`, `serve_endpoint.py` | out-of-time split, baseline-rule comparison, permutation importance, endpoint `voltwave-renewal-risk` |
| Gen AI | `src/ml/score_and_offers.py` | reason codes + next best action; `ai_query` drafts for the top 500 consented renewals |
| Lakebase | `src/lakebase/` | snapshot synced table, Postgres grants/index, latency checks, refresh task |
| Genie Agent | `src/genie/genie_agent.py` | agent as code (instructions, example SQL, join spec, benchmarks); 5 questions via Conversation API |
| Databricks App | `app/app.py`, `app/lakebase.py` | Lakebase reads + writes, Model Serving what-if, Genie chat, as the app service principal |
| Orchestration | `resources/voltwave.yml` | pipeline + 3 jobs, including the daily end-to-end job |

Design decisions and trade-offs: `docs/architecture.md`.

## How to run

Databricks CLI >= 1.0, a workspace with serverless, Lakebase and Apps. Set `catalog` / `warehouse_id` in `databricks.yml`.

```bash
databricks bundle deploy -t dev --profile <p>
databricks bundle run voltwave_generate_raw -t dev --profile <p>     # synthetic raw files
databricks bundle run voltwave_lakeflow -t dev --profile <p>         # bronze/silver/gold
python3 scripts/run_sql.py src/governance/uc_governance.sql          # UC governance (grants after the app exists)
databricks bundle run voltwave_ml -t dev --profile <p>               # train, serve, score, Gen AI
# Lakebase project + synced table: "Lakebase setup" in docs/architecture.md
uv run --with databricks-sdk python src/genie/genie_agent.py --profile <p>
databricks apps deploy voltwave-renewal-desk --source-code-path <workspace path>/app --profile <p>
databricks bundle run voltwave_end_to_end -t dev --profile <p>       # daily incremental run
```

## Evidence (`evidence/`, plain-text run output)

| File | Contents |
|---|---|
| `01_generate_raw_data.log` | rows landed per source, ground-truth churn, web leads, refactor re-check |
| `02_lakeflow_pipeline.log` | 3 pipeline updates (initial, incremental, post-refactor) and result queries |
| `03_ml_train_serve_score_genai.log` | metrics vs baseline, registered version, endpoint what-if, risk bands, Gen AI samples |
| `04_uc_governance.log` | tags, masked output, app grants |
| `05_lakebase_serving.log` | synced table, Postgres row counts, latency |
| `06_genie_agent.log` | Genie question -> SQL -> answer rows |
| `07_orchestration_and_app.log` | daily job task results; what each app tab returned |

Verified: every number in the outcome table. Assumed: the 25% save rate and the GBP-per-1,000 figure. The data is
synthetic, so magnitudes demonstrate the method, not real economics.

Built with Claude Code as the coding assistant, driving the Databricks CLI, SDK and Asset Bundles.
