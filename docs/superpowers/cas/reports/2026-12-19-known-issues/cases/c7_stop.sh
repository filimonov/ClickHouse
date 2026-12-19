#!/usr/bin/env bash
# usage: c7_stop.sh <db.table> <stop_after_s> : OPTIMIZE FINAL, then SYSTEM STOP MERGES after N s
B=/home/mfilimonov/workspace/ClickHouse/master/tmp/known-issues
Q=$B/srv/q.sh
T=$1
for r in 1 2 3; do $Q -q "INSERT INTO $T SELECT number+$r*100000000, randomPrintableASCII(60), randomPrintableASCII(60) FROM numbers(8000000)" -n; done
$Q -q "SYSTEM START MERGES $T"
( s=$(date +%s.%N); $Q -q "OPTIMIZE TABLE $T FINAL" > $B/logs/c7_opt_client2.txt 2>&1; echo "optimize client returned after $(echo "$(date +%s.%N)-$s" | bc) s: $(head -c 250 $B/logs/c7_opt_client2.txt)" ) &
sleep $2
echo "merges at stop time: $($Q -q "SELECT count(), max(elapsed), max(progress) FROM system.merges WHERE table='${T#*.}'")"
s=$(date +%s.%N)
$Q -q "SYSTEM STOP MERGES $T"
echo "SYSTEM STOP MERGES returned after $(echo "$(date +%s.%N)-$s" | bc) s"
wait
echo "parts now: $($Q -q "SELECT count() FROM system.parts WHERE active AND table='${T#*.}'")"
