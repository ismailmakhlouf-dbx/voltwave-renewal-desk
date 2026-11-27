-- Bronze: Raw EV charging session telemetry, partitioned by session_date (synthetic) via Auto Loader (incremental file ingestion).
CREATE OR REFRESH STREAMING TABLE charging_sessions
COMMENT 'Raw EV charging session telemetry, partitioned by session_date (synthetic)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/telemetry/charging', format => 'json');
