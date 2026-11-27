-- Bronze: Raw app/web/contact-centre engagement events (synthetic) via Auto Loader (incremental file ingestion).
CREATE OR REFRESH STREAMING TABLE engagement_events
COMMENT 'Raw app/web/contact-centre engagement events (synthetic)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/engagement/events', format => 'json');
