-- Bronze: Raw support chat transcripts, free text (synthetic) via Auto Loader (incremental file ingestion).
CREATE OR REFRESH STREAMING TABLE support_chats
COMMENT 'Raw support chat transcripts, free text (synthetic)'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/fevm_im_1_catalog/voltwave_landing/raw/support/chats', format => 'json');
