WITH r AS (SELECT gc_round_attempt_id, max(gc_round_number) rnd, anyIf(status, event_type='RoundFinish') o, maxIf(duration_microseconds, event_type='RoundFinish') d FROM system.cas_gc_log GROUP BY gc_round_attempt_id HAVING o='Ok' AND d > 20000000),
ph AS (SELECT rnd, phase, event_time_microseconds - toIntervalMicrosecond(duration_microseconds) AS ps, event_time_microseconds AS pe, duration_microseconds/1e6 AS psec
       FROM system.cas_gc_log g INNER JOIN r USING gc_round_attempt_id WHERE event_type='PhaseFinish' AND duration_microseconds > 500000),
b AS (SELECT event_time_microseconds AS t, 1 AS k,
    multiIf(
    remote_path LIKE '%/blob-intents/%', 'blob_intent',
    remote_path LIKE '%/blobs/%', 'blob',
    remote_path LIKE '%/staging/%', 'staging',
    remote_path LIKE '%/cas/manifests/%', 'manifest',
    remote_path LIKE '%/cas/ns/stream/%/_log/%', 'ref_log',
    remote_path LIKE '%/cas/ns/stream/%', 'ref_stream',
    remote_path LIKE '%/cas/ns/state/%', 'ns_state',
    remote_path LIKE '%/cas/ref_catalog%', 'ref_catalog',
    remote_path LIKE '%/gc/%', 'gc_meta', 'other') AS cat,
    event_type AS et, query_id = '' AS bg, replaceRegexpAll(thread_name, '[0-9]+', '') AS thr, elapsed_microseconds AS el,
    multiIf(error = '', '', error ILIKE '%timeout%', 'timeout', error ILIKE '%404%' OR error ILIKE '%NoSuchKey%' OR error ILIKE '%not found%' OR error ILIKE '%does not exist%', '404', error ILIKE '%precondition%' OR error ILIKE '%412%', '412', substring(error, 1, 40)) AS err
    FROM system.blob_storage_log)
SELECT rnd, phase, any(toString(ps)) AS start, round(any(psec), 1) AS phase_s, bg, thr, cat, et, err, count() AS n, round(sum(el)/1e6, 1) AS el_s,
       uniqExact(toStartOfSecond(t)) AS active_s, round(count()/any(psec), 1) AS per_s
FROM b ASOF INNER JOIN (SELECT *, 1 AS k FROM ph) p ON b.k = p.k AND b.t >= p.ps
WHERE b.t <= p.pe
GROUP BY rnd, phase, bg, thr, cat, et, err
ORDER BY rnd, start, bg DESC, n DESC
FORMAT TSVWithNames
