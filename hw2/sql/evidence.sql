\echo '=== meta.load_log'
SELECT batch_date, status, run_count, rows_in_batch,
       ods_upserted, ods_deleted, hist_closed, hist_inserted
FROM meta.load_log ORDER BY batch_date;
\echo '=== STG: строк по пакетам'
SELECT batch_date, count(*) FROM stg.posts_raw GROUP BY 1 ORDER BY 1;
\echo '=== ODS'
SELECT count(*) AS total, count(*) FILTER (WHERE is_deleted) AS deleted,
       count(DISTINCT post_id) AS uniq_keys FROM ods.posts;
\echo '=== SCD2'
SELECT count(*) AS versions, count(*) FILTER (WHERE is_current) AS current,
       count(DISTINCT post_id) AS posts FROM ods.posts_hist;
SELECT post_id, left(title, 30) AS title, valid_from, valid_to, is_current
FROM ods.posts_hist WHERE post_id IN (1, 2, 100, 101) 
ORDER BY post_id, valid_from;