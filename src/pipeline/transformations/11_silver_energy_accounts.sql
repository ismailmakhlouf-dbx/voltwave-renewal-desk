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
