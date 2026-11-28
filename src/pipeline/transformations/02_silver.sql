-- Silver: one clean row per customer. Dedupes CRM re-exports (latest updated_at wins),
-- normalises names / emails / UK phone numbers, and drops records that fail quality rules.
CREATE OR REFRESH MATERIALIZED VIEW voltwave_silver.customers (
  CONSTRAINT valid_customer_id EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_email EXPECT (email RLIKE '^[a-z0-9._%+-]+@[a-z0-9.-]+\\.[a-z]{2,}$') ON VIOLATION DROP ROW,
  CONSTRAINT valid_phone EXPECT (phone_e164 RLIKE '^\\+447[0-9]{9}$')
)
COMMENT 'Deduplicated, validated Voltwave customers (synthetic). Grain: customer_id.'
TBLPROPERTIES ('quality' = 'silver')
AS
WITH ranked AS (
  SELECT *, row_number() OVER (PARTITION BY customer_id ORDER BY to_timestamp(updated_at) DESC) AS rn
  FROM crm_customers
)
SELECT
  customer_id,
  initcap(lower(trim(first_name)))                                   AS first_name,
  initcap(lower(trim(last_name)))                                    AS last_name,
  lower(trim(email))                                                 AS email,
  concat('+44', regexp_replace(regexp_replace(phone, '[^0-9]', ''), '^(44|0)', '')) AS phone_e164,
  region,
  postcode_district,
  age_band,
  to_date(signup_date)                                               AS signup_date,
  cast(off_street_parking AS BOOLEAN)                                AS off_street_parking,
  cast(marketing_consent AS BOOLEAN)                                 AS marketing_consent,
  to_timestamp(updated_at)                                           AS updated_at
FROM ranked WHERE rn = 1 OR customer_id IS NULL;

-- Silver: typed energy supply accounts (one per energy customer).
CREATE OR REFRESH MATERIALIZED VIEW voltwave_silver.energy_accounts (
  CONSTRAINT has_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Energy supply accounts with tariff (synthetic). voltwave_ev_smart = smart EV off-peak tariff.'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT account_id, customer_id, tariff_code,
          tariff_code = 'voltwave_ev_smart' AS on_smart_ev_tariff,
          cast(smart_meter AS BOOLEAN) AS smart_meter,
          to_date(supply_start_date) AS supply_start_date,
          cast(avg_monthly_kwh AS DOUBLE) AS avg_monthly_kwh
   FROM energy_accounts;

-- Silver: typed lease contracts with a consistent date window.
CREATE OR REFRESH MATERIALIZED VIEW voltwave_silver.leases (
  CONSTRAINT valid_dates EXPECT (end_date > start_date) ON VIOLATION DROP ROW,
  CONSTRAINT valid_status EXPECT (status IN ('active', 'ended')) ON VIOLATION DROP ROW,
  CONSTRAINT outcome_on_ended EXPECT (status = 'active' OR renewal_outcome IN ('renewed', 'churned'))
)
COMMENT 'Lease contracts (synthetic). renewal_outcome is the label for ended leases.'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT lease_id, customer_id, vehicle_model,
          cast(monthly_cost_gbp AS DOUBLE) AS monthly_cost_gbp,
          cast(term_months AS INT) AS term_months,
          to_date(start_date) AS start_date, to_date(end_date) AS end_date,
          status, renewal_outcome
   FROM leases;

-- Silver: streaming clean-up of charging telemetry; telemetry glitches (kWh <= 0 or > 150) are dropped
-- and visible in the pipeline event log as expectation failures.
CREATE OR REFRESH STREAMING TABLE voltwave_silver.charging_sessions (
  CONSTRAINT valid_kwh EXPECT (kwh > 0 AND kwh <= 150) ON VIOLATION DROP ROW,
  CONSTRAINT valid_type EXPECT (charge_type IN ('home', 'public')) ON VIOLATION DROP ROW
)
COMMENT 'Validated charging sessions (synthetic). public sessions are the cost/churn pain point.'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT session_id, customer_id, lease_id, to_timestamp(started_at) AS started_at,
          to_date(session_date) AS session_date, charge_type,
          cast(kwh AS DOUBLE) AS kwh, cast(off_peak AS BOOLEAN) AS off_peak,
          cast(price_per_kwh_gbp AS DOUBLE) AS price_per_kwh_gbp,
          round(cast(kwh AS DOUBLE) * cast(price_per_kwh_gbp AS DOUBLE), 2) AS cost_gbp
   FROM STREAM(charging_sessions);

-- Silver: streaming engagement events (app opens, competitor price checks, complaints, renewal offer views).
CREATE OR REFRESH STREAMING TABLE voltwave_silver.engagement_events (
  CONSTRAINT has_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Customer engagement events (synthetic).'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT event_id, customer_id, to_timestamp(event_ts) AS event_ts, event_type, channel
   FROM STREAM(engagement_events);

-- Silver + Gen AI: each support chat is enriched ONCE (streaming table) with Databricks AI Functions:
-- sentiment for every chat, and a complaint reason only for negative/mixed chats (keeps token cost low).
CREATE OR REFRESH STREAMING TABLE voltwave_silver.support_chats
COMMENT 'Support chats enriched with AI sentiment + complaint reason (synthetic transcripts).'
TBLPROPERTIES ('quality' = 'silver')
AS
WITH s AS (
  SELECT chat_id, customer_id, to_timestamp(chat_ts) AS chat_ts, transcript,
         ai_analyze_sentiment(transcript) AS sentiment
  FROM STREAM(support_chats)
)
SELECT *,
  CASE WHEN sentiment IN ('negative', 'mixed') THEN
    ai_classify(transcript, ARRAY('public_charging_cost', 'home_charger_fault', 'renewal_price', 'billing_error', 'other'))
  END AS complaint_reason
FROM s;
