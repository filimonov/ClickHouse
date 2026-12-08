#!/bin/bash
# tracedump.sh NAME PORT : save GC-related trace_log samples (Real, CPU) with phase tags, before a stand is removed.
NAME=$1; P=$2; O=${GCB_WORK:?set GCB_WORK to a work directory}/profiles
curl -s "http://127.0.0.1:$P/" --data-binary "SYSTEM FLUSH LOGS" > /dev/null
n=$(curl -s "http://127.0.0.1:$P/" --data-binary "SELECT count() FROM system.cas_gc_log WHERE event_type='PhaseFinish' AND phase='ReduceBlobReferences' AND duration_microseconds>300000")
[ "${n:-0}" -gt 0 ] || { echo "$NAME:$P not the leader"; exit 0; }
curl -s --max-time 600 "http://127.0.0.1:$P/?allow_introspection_functions=1" --data-binary "
WITH ph AS (SELECT phase, gc_round_number AS round, event_time_microseconds - toIntervalMicrosecond(duration_microseconds) AS ps, event_time_microseconds AS pe, 1 AS k
            FROM system.cas_gc_log WHERE event_type = 'PhaseFinish' AND duration_microseconds > 300000),
     t AS (SELECT event_time_microseconds AS ts, 1 AS k, trace, trace_type, thread_id, replaceRegexpAll(thread_name, '[0-9]+', '') AS thr
           FROM system.trace_log WHERE trace_type IN ('Real', 'CPU') AND (thread_name LIKE 'CasGc%' OR thread_name LIKE 'ThreadPool%' OR thread_name = ''))
SELECT phase, trace_type, thr, count() AS n, uniqExact(thread_id) AS threads,
       arrayStringConcat(arrayMap(x -> replaceRegexpAll(replaceRegexpAll(demangle(addressToSymbol(x)), '\\\\(.*\$', ''), '^DB::Cas::|std::__1::', ''), arraySlice(trace, 1, 26)), ' < ') AS stack
FROM t ASOF INNER JOIN ph ON t.k = ph.k AND t.ts >= ph.ps WHERE t.ts <= ph.pe
GROUP BY phase, trace_type, thr, trace ORDER BY n DESC LIMIT 4000 FORMAT TSV" > $O/$NAME.trace_by_phase.tsv
curl -s --max-time 300 "http://127.0.0.1:$P/" --data-binary "SELECT phase, count() n, sum(duration_microseconds)/1e6 s FROM system.cas_gc_log WHERE event_type='PhaseFinish' AND duration_microseconds > 300000 GROUP BY phase FORMAT TSV" > $O/$NAME.phase_wall.tsv
echo "$NAME:$P $(wc -l < $O/$NAME.trace_by_phase.tsv) stack rows"
