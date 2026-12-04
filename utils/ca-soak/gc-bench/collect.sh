#!/bin/bash
# Periodic collector for a soak stand: per server, every PERIOD seconds, appends to OUT/
#   events.tsv        snapshot of system.events (ts, srv, event, value)
#   gc_log.jsonl      new rows of system.cas_gc_log
#   cas_log_agg.tsv   system.cas_log of the window, grouped by `event_type`, `status`, `reason_code` and `query_id = ''`
#   blob_agg.tsv      system.blob_storage_log of the window, grouped by path class
#   parts.tsv         active/outdated part counts and pool size
# Usage: collect.sh OUT PERIOD HTTP_PORT_1 HTTP_PORT_2 ; stops when OUT/stop exists.
OUT=$1; PERIOD=$2; shift 2; PORTS=("$@")
mkdir -p "$OUT"

q() { curl -s --max-time 120 "http://127.0.0.1:$1/" --data-binary "$2"; }

CATEGORY="multiIf(
    remote_path LIKE '%/blob-intents/%', 'blob_intent',
    remote_path LIKE '%/blobs/%', 'blob',
    remote_path LIKE '%/staging/%', 'staging',
    remote_path LIKE '%/cas/manifests/%', 'manifest',
    remote_path LIKE '%/cas/ns/stream/%/_log/%', 'ref_log',
    remote_path LIKE '%/cas/ns/stream/%', concat('ref_stream/', replaceRegexpAll(splitByChar('/', remote_path)[-1], '[0-9a-f]{8,}|[0-9]+', 'N')),
    remote_path LIKE '%/cas/ns/state/%', concat('ns_state/', replaceRegexpAll(splitByChar('/', remote_path)[-1], '[0-9a-f]{8,}|[0-9]+', 'N')),
    remote_path LIKE '%/cas/ref_catalog%', 'ref_catalog',
    remote_path LIKE '%/gc/server-roots/%', concat('gc_server_roots/', splitByChar('/', remote_path)[-1]),
    remote_path LIKE '%/gc/gen/%', concat('gc_gen/', replaceRegexpAll(splitByChar('/', remote_path)[-1], '[0-9a-f]{8,}|[0-9]+', 'N')),
    remote_path LIKE '%/gc/%', concat('gc/', replaceRegexpAll(arrayStringConcat(arraySlice(splitByChar('/', remote_path), 3), '/'), '[0-9a-f]{8,}|[0-9]+', 'N')),
    concat('other/', replaceRegexpAll(arrayStringConcat(arraySlice(splitByChar('/', remote_path), 2, 2), '/'), '[0-9a-f]{8,}|[0-9]+', 'N')))"

while [ ! -e "$OUT/stop" ]; do
    for i in "${!PORTS[@]}"; do
        port=${PORTS[$i]}; srv=$((i + 1))
        now=$(q "$port" "SELECT toUnixTimestamp(now())")
        [[ "$now" =~ ^[0-9]+$ ]] || { echo "$(date +%T) srv$srv unreachable" >> "$OUT/collector.log"; continue; }
        last_file="$OUT/last_$srv"; last=$(cat "$last_file" 2>/dev/null || echo $((now - PERIOD)))
        upto=$((now - 15))   # leave the system log flush interval out of the window

        q "$port" "SELECT $now, $srv, event, value FROM system.events FORMAT TSV" >> "$OUT/events.tsv"

        q "$port" "SYSTEM FLUSH LOGS cas_gc_log, cas_log, blob_storage_log" > /dev/null

        q "$port" "SELECT $srv AS srv, * FROM system.cas_gc_log
                   WHERE event_time >= $last AND event_time < $upto ORDER BY event_time_microseconds
                   FORMAT JSONEachRow" >> "$OUT/gc_log.jsonl"

        q "$port" "SELECT $upto, $srv, event_type, status, reason_code, query_id = '' AS background, count()
                   FROM system.cas_log WHERE event_time >= $last AND event_time < $upto
                   GROUP BY ALL FORMAT TSV" >> "$OUT/cas_log_agg.tsv"

        q "$port" "SELECT $upto, $srv, $CATEGORY AS category, event_type, query_id = '' AS background, replaceRegexpAll(thread_name, '[0-9]+', '') AS thread,
                          count(), sumIf(data_size, data_size != 18446744073709551615), countIf(error != ''),
                          sum(elapsed_microseconds)
                   FROM system.blob_storage_log WHERE event_time >= $last AND event_time < $upto
                   GROUP BY ALL FORMAT TSV" >> "$OUT/blob_agg.tsv"

        q "$port" "SELECT $upto, $srv, (SELECT countIf(active) FROM system.parts WHERE database NOT IN ('system')),
                          (SELECT countIf(NOT active) FROM system.parts WHERE database NOT IN ('system')),
                          (SELECT count() FROM system.tables WHERE database NOT IN ('system','INFORMATION_SCHEMA','information_schema'))
                   FORMAT TSV" >> "$OUT/parts.tsv"

        echo "$upto" > "$last_file"
        echo "$(date +%T) srv$srv window $last..$upto ok" >> "$OUT/collector.log"
    done
    for _ in $(seq $((PERIOD / 5))); do [ -e "$OUT/stop" ] && break; sleep 5; done
done
echo "$(date +%T) stopped" >> "$OUT/collector.log"
