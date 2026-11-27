-- Silver: streaming engagement events (app opens, competitor price checks, complaints, renewal offer views).
CREATE OR REFRESH STREAMING TABLE voltwave_silver.engagement_events (
  CONSTRAINT has_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Customer engagement events (synthetic).'
TBLPROPERTIES ('quality' = 'silver')
AS SELECT event_id, customer_id, to_timestamp(event_ts) AS event_ts, event_type, channel
   FROM STREAM(engagement_events);
