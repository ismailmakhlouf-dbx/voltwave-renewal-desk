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
