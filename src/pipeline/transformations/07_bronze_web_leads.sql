-- Bronze: web quote-form leads (JSON) via Auto Loader. No customer_id - resolved to customers by the
-- CustomerLake Identity Project (Profile Agents) using name / email / phone matching rules.
CREATE OR REFRESH STREAMING TABLE web_leads
COMMENT 'Raw web quote-form leads without customer_id; identity-resolution source (synthetic).'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/marketing/web_leads', format => 'json');
