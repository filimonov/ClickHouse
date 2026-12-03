#!/bin/bash
# gcstacks.sh NAME PORT : aggregated Real and CPU stacks of GC rounds (the scheduler thread and SYSTEM CAS GC RUN queries).
NAME=$1; P=$2; O=${GCB_WORK:?set GCB_WORK to a work directory}/profiles
q() { curl -s --max-time 300 "http://127.0.0.1:$P/?allow_introspection_functions=1" --data-binary "$1"; }
q "SYSTEM FLUSH LOGS" > /dev/null
for T in Real CPU; do
q "WITH gcq AS (SELECT query_id FROM system.query_log WHERE query ILIKE 'SYSTEM CAS GC RUN%' AND type = 'QueryFinish')
   SELECT count() AS samples, if(query_id = '', 'bg', 'manual') AS src, replaceRegexpAll(thread_name, '[0-9]+', '') AS thr,
          arrayStringConcat(arrayMap(x -> replaceRegexpAll(demangle(addressToSymbol(x)), '\\\\(.*\$', ''), arraySlice(trace, 1, 14)), ' <- ') AS stack
   FROM system.trace_log
   WHERE trace_type = '$T' AND (thread_name LIKE 'CasGc%' OR query_id IN (SELECT query_id FROM gcq))
   GROUP BY src, thr, trace ORDER BY samples DESC LIMIT 60 FORMAT TSV" > $O/$NAME.stacks_$T.$P.tsv
done
q "SELECT trace_type, if(query_id = '', 'bg', 'manual') src, replaceRegexpAll(thread_name, '[0-9]+', '') thr, count() FROM system.trace_log WHERE thread_name LIKE 'CasGc%' OR query_id IN (SELECT query_id FROM system.query_log WHERE query ILIKE 'SYSTEM CAS GC RUN%') GROUP BY ALL ORDER BY 4 DESC LIMIT 20 FORMAT TSV" > $O/$NAME.stacks_summary.$P.tsv
wc -l $O/$NAME.stacks_*.$P.tsv | tail -n 4
