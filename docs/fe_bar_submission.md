# FE Bar submission - draft answers

> Synthetic data only. Voltwave Energy & EV Leasing is fictional.

**Customer name:** Voltwave Energy & EV Leasing (fictional, synthetic data)

**Industry / vertical:** Energy & Utilities - retail energy supply with EV leasing (Automotive / Mobility adjacent)

## Business challenge

About 30% of Voltwave's EV lessees don't renew, and the company only finds out when the car is returned. Retention
works from a spreadsheet rule ("high monthly cost and lease ending soon") that misses almost half of the customers who
leave, gives agents no reason to act on, and leaves every agent writing their own offer. The signals that predict
churn are spread across six systems that don't talk to each other: CRM, energy billing, leasing, home and public
charging telemetry, app and web engagement, and support chats. One example is a lessee who charges mostly on
expensive public chargers, isn't on the smart EV tariff, and has just complained about a home charger fault. Web
leads arrive with no customer ID, so the same household shows up as a "new prospect". In the synthetic dataset,
GBP 38.6m of annual lease revenue sits in 6,569 high or critical-risk leases ending within 180 days.

## How the Databricks solution addresses it

One governed, end-to-end journey, deployed as a Databricks Asset Bundle on serverless:

1. **Lakeflow Spark Declarative Pipelines** ingest 7 raw sources from a UC Volume with Auto Loader into bronze
   streaming tables.
   - Silver: dedupes customers, normalises phones to E.164, and enforces data-quality expectations. In this run it
     dropped 9,682 invalid kWh readings and 300 null customer IDs.
   - AI Functions in SQL add sentiment to every support chat and classify complaint reasons (public charging cost,
     charger fault, renewal price, billing error).
   - Gold: builds one feature row per lease with a 90-day behaviour window, plus a customer 360.
2. **Unity Catalog** governs everything.
   - Governed business and layer tags, plus PII classification on contact columns.
   - A masking function and a governed contact view enforce consent.
   - The app's service principal gets least-privilege grants.
   - The model is registered in UC with a `@champion` alias.
3. **ML:** a gradient-boosted renewal-risk model is tracked in MLflow and validated out-of-time against the incumbent
   rule. It is served on a scale-to-zero **Model Serving** endpoint for live what-if scoring.
4. **Gen AI:** `ai_query` with Claude Haiku 4.5 drafts a personalised, policy-bounded retention message for the top
   500 consented renewals. It uses deterministic reason codes and a next best action, and a human approves every
   message.
5. **Lakebase (Postgres):** a synced table serves the renewal queue to the app with millisecond lookups. Agent
   decisions are written transactionally to `app.offer_decisions`.
6. **Genie Agent** "Voltwave Renewals" over the gold tables, defined as code with instructions, example SQL, a join
   spec and benchmarks. It is also embedded in the app.
7. **Databricks App** "Renewal Desk" (Streamlit) has four tabs:
   - prioritised queue
   - customer view with a live re-score ("what if we move them to the smart tariff bundle?")
   - approve or reject the AI-drafted offer
   - an Ask Genie tab
8. A **daily Lakeflow Job** orchestrates the chain: land telemetry, run the pipeline, score and run Gen AI, then
   refresh Lakebase. It ran successfully in about 8 minutes (`run_evidence/07_end_to_end_job.log`).
9. **Extension:** a CustomerLake Identity Project resolves anonymous web leads to known customers. A ground-truth
   crosswalk is kept to measure accuracy.

## AI tools used, workflow, decisions and trade-offs

**Tools:** Claude Code (Anthropic) as the coding agent, driving the Databricks CLI, Python SDK, Asset Bundles and
Chrome DevTools for UI verification. Databricks Genie mapped columns for the identity resolution project.

**Workflow:**
1. Business framing and KPIs first.
2. A synthetic generator with deliberately planted dirty data and a known causal signal.
3. Deploy the bundle, run, read the logs, fix, and re-run.
4. Every stage ends with text evidence committed to `run_evidence/`.
5. The app was verified tab by tab against the deployed URL.

**Decisions and trade-offs:**
- **SQL Lakeflow over notebooks:** lineage, expectations and incremental refresh come with no orchestration code.
- **AI Functions applied selectively:** `ai_classify` runs only on negative or mixed chats, about 60% fewer calls.
- **Model judged against the current rule at the same call budget, not just on AUC:** that is the decision retention
  actually makes.
- **Gradient-boosted trees over deep learning:** tabular data, fast to train, explainable, cheap to serve.
- **Gen AI writes the words; deterministic rules choose the action;** a human approves before anything is sent.
  Gen AI is limited to 500 high-value renewals to keep pay-per-token cost bounded.
- **Lakebase for operational reads and writes, Delta for analytics.** A snapshot synced table keeps a single source of
  truth. It sits inside a standard UC catalog, so no CREATE CATALOG privilege is needed.
- **Everything serverless and scale-to-zero.**

**Issues the agent hit and fixed:**
- `Decimal` values not JSON-serialisable when logging the model
- the SDK alias lookup API
- the serving config needing a `name`
- workspace governed-tag policies limiting tag values
- the Lakebase catalog needing a privilege I didn't have, so I used a synced table in a standard catalog instead

## Business outcomes and impact (synthetic, verified in `run_evidence/`)

**For the exec sponsor (Chief Customer Officer / CFO):**
- **GBP 38.6m** of annual lease revenue is at risk in 6,569 high or critical leases ending within 180 days. It is now
  visible and prioritised in one queue.
- At the same outreach budget as today, the model reaches **69.3%** of churners vs **56.2%** with the current rule
  (+13.1 pts). Precision is **58.8% vs 47.7%**, so there are fewer wasted calls.
- *Illustrative, assumption-based:* at a 25% save rate on reached customers, that is about **GBP 190k retained
  annual revenue per 1,000 would-be churners**, before the energy cross-sell.

**For the domain owner (Head of Retention / EV Leasing):**
- The biggest lever, quantified: historical churn is **9.5%** on the smart EV tariff vs **40.6%** without, and
  **97.1%** of at-risk lessees aren't on it. For the smoke-test lessee, the bundle cuts risk **0.86 to 0.36**.
- **500** personalised offers are drafted and ready for approval. Agents edit instead of writing from scratch.
- Explainable reason codes and a next best action on every lease. Live what-if takes 247 ms; Lakebase lookups are
  p50 22 ms.
- Self-serve answers from the Genie Agent, e.g. "Which regions have the most high-risk leases ending in 90 days?"
  (Scotland 391, London 385, Yorkshire 383).

**GitHub repo link:** https://github.com/ismailmakhlouf-dbx/voltwave-renewal-desk

**Deck file:** `deck/Voltwave_Renewal_Desk.pdf`

**Local repo folder:** `~/demos/voltwave-renewals`

**Conversation ID (optional):** 99719443-9592-45a9-98a9-4ced95fe8cc1

**Attestation and full name:** to be completed by the submitter.
