-- Bronze: CRM customer export (CSV) via Auto Loader. Kept as strings; typing happens in silver.
CREATE OR REFRESH STREAMING TABLE crm_customers
COMMENT 'Raw CRM customer extract (synthetic). Contains duplicates, messy casing and bad emails by design.'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/crm/customers', format => 'csv', header => true, inferColumnTypes => false);
