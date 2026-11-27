-- Gold: daily charging KPIs by region and charge type (for Genie and the app trend chart).
CREATE OR REFRESH MATERIALIZED VIEW voltwave_gold.charging_daily
COMMENT 'Daily charging sessions, kWh and spend by region and charge_type (synthetic).'
TBLPROPERTIES ('quality' = 'gold')
AS SELECT s.session_date, c.region, s.charge_type,
          count(*) AS sessions, round(sum(s.kwh), 1) AS kwh, round(sum(s.cost_gbp), 2) AS spend_gbp,
          round(avg(CASE WHEN s.off_peak THEN 1.0 ELSE 0.0 END), 3) AS off_peak_share
   FROM voltwave_silver.charging_sessions s JOIN voltwave_silver.customers c USING (customer_id)
   GROUP BY ALL;
