-- Bronze: CRM customer export (CSV) via Auto Loader. Kept as strings; typing happens in silver.
CREATE OR REFRESH STREAMING TABLE crm_customers
COMMENT 'Raw CRM customer extract (synthetic). Contains duplicates, messy casing and bad emails by design.'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/crm/customers', format => 'csv', header => true, inferColumnTypes => false);

-- Bronze: Raw energy supply accounts and tariff (synthetic) via Auto Loader (incremental file ingestion).
CREATE OR REFRESH STREAMING TABLE energy_accounts
COMMENT 'Raw energy supply accounts and tariff (synthetic)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/energy/accounts', format => 'json');

-- Bronze: Raw lease contracts; ended leases carry renewal_outcome (synthetic) via Auto Loader (incremental file ingestion).
CREATE OR REFRESH STREAMING TABLE leases
COMMENT 'Raw lease contracts; ended leases carry renewal_outcome (synthetic)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/leasing/leases', format => 'json');

-- Bronze: Raw EV charging session telemetry, partitioned by session_date (synthetic) via Auto Loader (incremental file ingestion).
CREATE OR REFRESH STREAMING TABLE charging_sessions
COMMENT 'Raw EV charging session telemetry, partitioned by session_date (synthetic)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/telemetry/charging', format => 'json');

-- Bronze: Raw app/web/contact-centre engagement events (synthetic) via Auto Loader (incremental file ingestion).
CREATE OR REFRESH STREAMING TABLE engagement_events
COMMENT 'Raw app/web/contact-centre engagement events (synthetic)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/engagement/events', format => 'json');

-- Bronze: Raw support chat transcripts, free text (synthetic) via Auto Loader (incremental file ingestion).
CREATE OR REFRESH STREAMING TABLE support_chats
COMMENT 'Raw support chat transcripts, free text (synthetic)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/support/chats', format => 'json');

-- Bronze: web quote-form leads (JSON) via Auto Loader. No customer_id - resolved to customers by the
-- CustomerLake Identity Project (Profile Agents) using name / email / phone matching rules.
CREATE OR REFRESH STREAMING TABLE web_leads
COMMENT 'Raw web quote-form leads without customer_id; identity-resolution source (synthetic).'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/marketing/web_leads', format => 'json');
