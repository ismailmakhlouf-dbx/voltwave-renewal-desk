-- Gold: one row per lease = the ML feature table. Behaviour is measured over the 90 days BEFORE the
-- reference date (lease end for historical leases, today for active leases) so training and scoring
-- use exactly the same feature logic (no label leakage). label_churned is NULL for active leases.
CREATE OR REFRESH MATERIALIZED VIEW voltwave_gold.lease_features
COMMENT 'ML feature table for lease renewal risk (synthetic). Grain: lease_id. label_churned = 1 if an ended lease was not renewed.'
TBLPROPERTIES ('quality' = 'gold')
AS
WITH l AS (
  SELECT l.*, CASE WHEN status = 'active' THEN current_date() ELSE end_date END AS ref_date
  FROM voltwave_silver.leases l
),
chg AS (
  SELECT l.lease_id,
         count(*)                                              AS sessions_90d,
         count_if(s.charge_type = 'public')                    AS public_sessions_90d,
         round(sum(s.kwh), 1)                                  AS kwh_90d,
         round(sum(CASE WHEN s.charge_type = 'public' THEN s.cost_gbp ELSE 0 END), 2) AS public_spend_gbp_90d,
         round(avg(CASE WHEN s.off_peak THEN 1.0 ELSE 0.0 END), 3) AS off_peak_share_90d
  FROM l JOIN voltwave_silver.charging_sessions s
    ON s.lease_id = l.lease_id AND s.started_at >= l.ref_date - INTERVAL 90 DAYS AND s.started_at < l.ref_date + INTERVAL 1 DAY
  GROUP BY l.lease_id
),
eng AS (
  SELECT l.lease_id,
         count_if(e.event_type = 'app_open')               AS app_opens_90d,
         count_if(e.event_type = 'competitor_price_check') AS competitor_checks_90d,
         count_if(e.event_type = 'complaint_logged')       AS complaints_90d,
         count_if(e.event_type = 'renewal_offer_view')     AS renewal_offer_views_90d
  FROM l JOIN voltwave_silver.engagement_events e
    ON e.customer_id = l.customer_id AND e.event_ts >= l.ref_date - INTERVAL 90 DAYS AND e.event_ts < l.ref_date + INTERVAL 1 DAY
  GROUP BY l.lease_id
),
chat AS (
  SELECT l.lease_id,
         count(*) AS chats_90d,
         count_if(c.sentiment IN ('negative', 'mixed')) AS negative_chats_90d,
         max_by(c.complaint_reason, c.chat_ts) AS last_complaint_reason
  FROM l JOIN voltwave_silver.support_chats c
    ON c.customer_id = l.customer_id AND c.chat_ts >= l.ref_date - INTERVAL 90 DAYS AND c.chat_ts < l.ref_date + INTERVAL 1 DAY
  GROUP BY l.lease_id
)
SELECT
  l.lease_id, l.customer_id, l.status, l.ref_date, l.start_date, l.end_date,
  datediff(l.end_date, current_date())                         AS days_to_lease_end,
  l.vehicle_model, l.monthly_cost_gbp, l.term_months,
  c.region, c.age_band, c.off_street_parking, c.marketing_consent,
  datediff(l.ref_date, c.signup_date)                          AS tenure_days,
  ea.account_id IS NOT NULL                                    AS is_energy_customer,
  coalesce(ea.on_smart_ev_tariff, false)                       AS on_smart_ev_tariff,
  coalesce(ea.tariff_code, 'none')                             AS tariff_code,
  coalesce(chg.sessions_90d, 0)                                AS sessions_90d,
  coalesce(chg.public_sessions_90d, 0)                         AS public_sessions_90d,
  round(coalesce(chg.public_sessions_90d / nullif(chg.sessions_90d, 0), 0), 3) AS public_share_90d,
  coalesce(chg.kwh_90d, 0)                                     AS kwh_90d,
  coalesce(chg.public_spend_gbp_90d, 0)                        AS public_spend_gbp_90d,
  coalesce(chg.off_peak_share_90d, 0)                          AS off_peak_share_90d,
  coalesce(eng.app_opens_90d, 0)                               AS app_opens_90d,
  coalesce(eng.competitor_checks_90d, 0)                       AS competitor_checks_90d,
  coalesce(eng.complaints_90d, 0)                              AS complaints_90d,
  coalesce(eng.renewal_offer_views_90d, 0)                     AS renewal_offer_views_90d,
  coalesce(chat.chats_90d, 0)                                  AS chats_90d,
  coalesce(chat.negative_chats_90d, 0)                         AS negative_chats_90d,
  chat.last_complaint_reason,
  CASE WHEN l.renewal_outcome = 'churned' THEN 1 WHEN l.renewal_outcome = 'renewed' THEN 0 END AS label_churned
FROM l
JOIN voltwave_silver.customers c ON c.customer_id = l.customer_id
LEFT JOIN voltwave_silver.energy_accounts ea ON ea.customer_id = l.customer_id
LEFT JOIN chg  ON chg.lease_id = l.lease_id
LEFT JOIN eng  ON eng.lease_id = l.lease_id
LEFT JOIN chat ON chat.lease_id = l.lease_id;

-- Gold: customer 360 for analysts and Genie (current active lease + energy relationship + behaviour).
CREATE OR REFRESH MATERIALIZED VIEW voltwave_gold.customer_360
COMMENT 'One row per customer with their active lease, energy relationship and last-90-day behaviour (synthetic).'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT customer_id, lease_id AS active_lease_id, region, age_band, off_street_parking, marketing_consent,
          tenure_days, vehicle_model, monthly_cost_gbp, end_date AS lease_end_date, days_to_lease_end,
          is_energy_customer, on_smart_ev_tariff, tariff_code,
          sessions_90d, public_share_90d, public_spend_gbp_90d, app_opens_90d,
          competitor_checks_90d, complaints_90d, negative_chats_90d, last_complaint_reason
   FROM voltwave_gold.lease_features WHERE status = 'active';

-- Gold: daily charging KPIs by region and charge type (for Genie and the app trend chart).
CREATE OR REFRESH MATERIALIZED VIEW voltwave_gold.charging_daily
COMMENT 'Daily charging sessions, kWh and spend by region and charge_type (synthetic).'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT s.session_date, c.region, s.charge_type,
          count(*) AS sessions, round(sum(s.kwh), 1) AS kwh, round(sum(s.cost_gbp), 2) AS spend_gbp,
          round(avg(CASE WHEN s.off_peak THEN 1.0 ELSE 0.0 END), 3) AS off_peak_share
   FROM voltwave_silver.charging_sessions s JOIN voltwave_silver.customers c USING (customer_id)
   GROUP BY ALL;
