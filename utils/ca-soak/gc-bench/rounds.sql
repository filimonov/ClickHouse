-- Rounds of the GC leader that did work or failed. Run on each server; the leader is the one with rows.
SELECT gc_round_number AS round, toString(event_time) AS finished, status, if(error_code = 0, '', errorCodeToName(error_code)) AS error_name, round(duration_microseconds / 1e6) AS seconds,
       blobs_condemned AS condemned, blob_deletes_answered AS bodies_deleted, manifests_deleted,
       blob_delete_failures AS body_delete_failed, substring(error, 1, 160) AS error
FROM system.cas_gc_log
WHERE event_type = 'RoundFinish' AND status NOT IN ('NotLeader', 'TooFewChanges')
  AND (blobs_condemned > 0 OR blob_deletes_answered > 0 OR status != 'Ok')
ORDER BY event_time
FORMAT TSVWithNames
