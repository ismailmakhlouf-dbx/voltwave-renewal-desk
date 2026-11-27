# Architecture and design decisions (synthetic data)

## Layers and objects

| Layer | Objects (catalog `fevm_im_1_catalog`, change via `databricks.yml`) |
|---|---|
| Landing | Volume `voltwave_landing.raw` - CSV/JSON/Parquet files from 7 synthetic source systems |
| Bronze (Lakeflow streaming tables, Auto Loader) | `crm_customers`, `energy_accounts`, `leases`, `charging_sessions`, `engagement_events`, `support_chats`, `web_leads` |
| Silver (Lakeflow) | `customers` (MV, dedupe + E.164 phones + DQ), `energy_accounts`, `leases`, `charging_sessions` (ST, kWh expectation), `engagement_events`, `support_chats` (ST, `ai_analyze_sentiment` + `ai_classify`) |
| Gold (Lakeflow) | `lease_features` (one row per lease, 90-day behaviour window), `customer_360`, `charging_daily` |
| Gold (ML job) | `renewal_risk_scores`, `retention_offers`, `renewal_desk` (CDF on, PK `lease_id`), model `lease_renewal_risk@champion` |
| Governed view | `voltwave_gold.v_retention_contacts` (email/phone masked by `mask_contact` unless in `voltwave_pii_readers`) |
| Serving | Model Serving `voltwave-renewal-risk`; Lakebase project `voltwave-renewals` (branch `production`) with synced table `voltwave_serving.renewal_desk` and app table `app.offer_decisions` |
| Consumption | Genie Agent "Voltwave Renewals (synthetic)"; Databricks App `voltwave-renewal-desk` |

## Lakebase setup

```bash
databricks postgres create-project voltwave-renewals --json '{"spec": {"display_name": "Voltwave Renewal Desk"}}' --profile <p>
# schema for the synced table's UC entry
databricks experimental aitools tools query "CREATE SCHEMA IF NOT EXISTS <catalog>.voltwave_serving" --profile <p>
databricks postgres create-synced-table <catalog>.voltwave_serving.renewal_desk --json '{"spec": {
  "source_table_full_name": "<catalog>.voltwave_gold.renewal_desk", "primary_key_columns": ["lease_id"],
  "scheduling_policy": "SNAPSHOT", "branch": "projects/voltwave-renewals/branches/production",
  "postgres_database": "databricks_postgres", "create_database_objects_if_missing": true,
  "new_pipeline_spec": {"storage_catalog": "<catalog>", "storage_schema": "voltwave_serving"}}}' --profile <p>
uv run --with databricks-sdk --with "psycopg[binary]" python src/lakebase/setup_and_verify.py   # grants, index, latency
```

The daily job refreshes the synced table with `src/lakebase/refresh_synced_table.py`.

## Key decisions and trade-offs

1. **Lakeflow SQL, not notebooks.** Declarative streaming tables and MVs give lineage, expectations and incremental
   refresh with no orchestration code. Python stays only where it adds value (synthetic generator, ML).
2. **AI Functions inside the pipeline, cost-bounded.** `ai_analyze_sentiment` runs on every chat; `ai_classify` only
   on negative/mixed chats (12,118 of 31,438 rows, about 39%), cutting `ai_classify` calls by about 60% with no loss of
   complaint-reason insight (positive/neutral chats have no complaint to classify).
3. **Out-of-time evaluation against the incumbent rule.** The model is judged on what retention cares about - recall
   and precision at the *same call budget* as today's rule - not just AUC.
4. **Gradient-boosted trees over deep learning.** Tabular data with about 50k labelled leases; HistGradientBoosting
   trains in seconds on serverless, is explainable with permutation importance, and serves cheaply.
5. **Reason codes + next best action are deterministic rules on top of the score.** Agents get a stable "why" and a
   policy-compliant action; Gen AI only writes the wording, and a human approves every message.
6. **Gen AI limited to the top 500 consented renewals.** `ai_query` pay-per-token on a small, high-value cohort keeps
   cost predictable; the prompt forbids inventing discounts beyond the chosen action.
7. **Lakebase for the app, Delta for analytics.** The app needs millisecond point lookups and transactional writes
   (decisions). A snapshot synced table keeps one source of truth in UC; decisions write back to Postgres.
8. **Synced table inside a standard UC catalog.** Avoids needing a dedicated Lakebase catalog (no CREATE CATALOG
   permission required).
9. **Least privilege for the app.** The app service principal gets USE + SELECT on gold only, CAN_QUERY on the
   endpoint, CAN_RUN on the Genie Agent and its own Postgres schema; it never touches raw PII.
10. **Genie Agent defined as code.** Instructions, example SQL, join spec and benchmarks live in
    `src/genie/genie_agent.py`, so the agent is versioned and reproducible.
11. **Everything scale-to-zero / serverless.** Pipeline, jobs, SQL warehouse, serving endpoint and Lakebase autoscale
    down when idle, so the demo costs little between runs.

## Identity resolution extension (CustomerLake Profile Agents)

Web leads arrive with no customer id, only name/email/phone variants. A CustomerLake Identity Project
("Voltwave Customer Identity (synthetic)") matches `voltwave_bronze.web_leads` to `voltwave_silver.customers`, writing
unified profiles to `voltwave_identity`. The generator keeps a ground-truth crosswalk in
`/Volumes/<catalog>/voltwave_landing/raw/_ground_truth/web_lead_crosswalk` (62,717 matchable leads, 15,000 true
prospects) to measure match precision/recall. Status: sources mapped, matching rules being generated (Private Preview).
