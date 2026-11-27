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
