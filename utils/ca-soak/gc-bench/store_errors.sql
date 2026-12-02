-- Object store answers per ten minutes: aborted delete keys, refusals, and requests that succeeded.
SELECT toStartOfInterval(event_time, INTERVAL 10 MINUTE) AS t,
       countIf(event_type = 'Delete' AND error = '') AS delete_keys_ok,
       countIf(event_type = 'Delete' AND error ILIKE '%timeout%') AS delete_keys_timed_out,
       countIf(error ILIKE '%unavailable%') AS service_unavailable,
       countIf(event_type != 'Delete' AND error ILIKE '%timeout%') AS other_timeouts,
       countIf(event_type IN ('Upload', 'Read') AND error = '') AS reads_and_writes_ok
FROM system.blob_storage_log
GROUP BY t ORDER BY t
FORMAT TSVWithNames
