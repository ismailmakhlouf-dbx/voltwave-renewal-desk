-- Bronze: Raw energy supply accounts and tariff (synthetic) via Auto Loader (incremental file ingestion).
CREATE OR REFRESH STREAMING TABLE energy_accounts
COMMENT 'Raw energy supply accounts and tariff (synthetic)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/energy/accounts', format => 'json');
