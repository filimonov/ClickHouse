#!/usr/bin/env bash
# usage: c7_kill.sh <db.table> <kill_after_s>
B=/home/mfilimonov/workspace/ClickHouse/master/tmp/known-issues
Q=$B/srv/q.sh
T=$1
QID="opt_$$"
$Q -q "SYSTEM START MERGES $T"
( s=$(date +%s.%N); $Q --query_id "$QID" -q "OPTIMIZE TABLE $T FINAL" > $B/logs/c7_opt_client.txt 2>&1; echo "optimize client returned after $(echo "$(date +%s.%N)-$s" | bc) s: $(head -c 300 $B/logs/c7_opt_client.txt)" ) &
sleep $2
echo "merges at kill time: $($Q -q "SELECT count(), max(elapsed), max(progress), formatReadableSize(max(bytes_read_uncompressed)) FROM system.merges WHERE table='${T#*.}'")"
s=$(date +%s.%N)
$Q -q "KILL QUERY WHERE query_id='$QID' SYNC"
echo "KILL QUERY SYNC returned after $(echo "$(date +%s.%N)-$s" | bc) s"
for i in 1 2 3 4 5 6; do
  echo "after kill +$i s merges: $($Q -q "SELECT count(), max(elapsed), max(progress) FROM system.merges WHERE table='${T#*.}'")"
  sleep 1
done
wait
