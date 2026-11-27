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
