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
