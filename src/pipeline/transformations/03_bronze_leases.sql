-- Bronze: Raw lease contracts; ended leases carry renewal_outcome (synthetic) via Auto Loader (incremental file ingestion).
CREATE OR REFRESH STREAMING TABLE leases
COMMENT 'Raw lease contracts; ended leases carry renewal_outcome (synthetic)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/leasing/leases', format => 'json');
