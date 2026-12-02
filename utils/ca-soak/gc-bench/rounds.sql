-- Rounds of the GC leader that did work or failed. Run on each server; the leader is the one with rows.
SELECT round, toString(event_time) AS finished, outcome, round(duration_ms / 1000) AS seconds,
       entries_condemned AS condemned, entries_bodies_deleted AS bodies_deleted, manifests_deleted,
       entries_body_delete_failed AS body_delete_failed, substring(error, 1, 160) AS error
FROM system.cas_gc_log
WHERE event_type = 'Finish' AND outcome NOT IN ('NotALeader', 'Deferred')
  AND (entries_condemned > 0 OR entries_bodies_deleted > 0 OR outcome != 'Success')
ORDER BY event_time
FORMAT TSVWithNames
