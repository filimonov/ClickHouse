#!/bin/bash
# phasestacks.sh PORT PHASE TYPE(Real|CPU) [DEPTH] : stacks of the GC scheduler thread inside one phase of Success rounds.
P=$1; PH=$2; T=$3; D=${4:-12}
curl -s --max-time 300 "http://127.0.0.1:$P/?allow_introspection_functions=1" --data-binary "
WITH ph AS (SELECT event_time_microseconds - toIntervalMicrosecond(phase_duration_microseconds) AS ps, event_time_microseconds AS pe, 1 AS k
            FROM system.cas_gc_log WHERE event_type = 'Phase' AND phase = '$PH' AND phase_duration_microseconds > 300000),
     t AS (SELECT event_time_microseconds AS ts, 1 AS k, trace FROM system.trace_log WHERE trace_type = '$T' AND thread_name LIKE 'CasGcSched%')
SELECT count() AS n, round(100 * n / sum(n) OVER (), 1) AS pct,
       arrayStringConcat(arrayMap(x -> replaceRegexpAll(replaceRegexpAll(demangle(addressToSymbol(x)), '\\\\(.*\$', ''), '^DB::Cas::|std::__1::', ''), arraySlice(trace, 1, $D)), ' < ') AS stack
FROM t ASOF INNER JOIN ph ON t.k = ph.k AND t.ts >= ph.ps WHERE t.ts <= ph.pe
GROUP BY trace ORDER BY n DESC LIMIT 25 FORMAT TSV"
