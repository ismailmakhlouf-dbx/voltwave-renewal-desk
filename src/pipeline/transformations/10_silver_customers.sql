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
