#!/usr/bin/env bash
# usage: c10_attempt.sh <n> <kill_delay_s>
B=/home/mfilimonov/workspace/ClickHouse/master/tmp/known-issues
Q1="$B/srv/q.sh"; Q2="$B/srv/q.sh --host 127.0.0.2"
N=$1; D=$2; T=k10m.t$N
$Q1 -q "CREATE DATABASE IF NOT EXISTS k10m"; $Q2 -q "CREATE DATABASE IF NOT EXISTS k10m"
$Q1 -q "CREATE TABLE $T (id UInt64, v String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/k10_$N', '{replica}') ORDER BY id SETTINGS storage_policy='local_cas', max_bytes_to_merge_at_max_space_in_pool=1, max_bytes_to_merge_at_min_space_in_pool=1"
sleep 2
$Q1 -q "EXISTS TABLE $T" | grep -q 1 || { echo SETUP FAILED; exit 1; }
$Q2 -q "CREATE TABLE IF NOT EXISTS $T (id UInt64, v String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/k10_$N', '{replica}') ORDER BY id SETTINGS storage_policy='local_cas', max_bytes_to_merge_at_max_space_in_pool=1, max_bytes_to_merge_at_min_space_in_pool=1"
$Q1 -q "SYSTEM STOP MERGES $T"; $Q2 -q "SYSTEM STOP MERGES $T"
$Q1 -q "INSERT INTO $T SELECT number, randomPrintableASCII(50) FROM numbers(${ROWS:-200000}) SETTINGS max_block_size=1000, max_insert_block_size=1000, min_insert_block_size_rows=1000, min_insert_block_size_bytes=0, max_insert_threads=1, max_threads=1"
$Q1 -q "SYSTEM SYNC REPLICA $T LIGHTWEIGHT"; $Q2 -q "SYSTEM SYNC REPLICA $T LIGHTWEIGHT"
echo "before: r1 $($Q1 -q "SELECT count(), uniqExact(id), count(DISTINCT _part) FROM $T") r2 $($Q2 -q "SELECT count(), uniqExact(id), count(DISTINCT _part) FROM $T")"
echo "r2 parts by disk: $($Q2 -q "SELECT disk_name, count() FROM system.parts WHERE active AND database='k10m' AND table='t$N' GROUP BY disk_name" | tr '\n' ' ')"
( s=$(date +%s.%N); $Q2 -q "ALTER TABLE $T MOVE PARTITION ID 'all' TO VOLUME 'cvol'" > $B/logs/c10_move_$N.txt 2>&1; echo "move client on r2 returned after $(echo "$(date +%s.%N)-$s"|bc) s: $(head -c 200 $B/logs/c10_move_$N.txt)" ) &
sleep $D
R2=$(cat $B/srv2/server.pid)
echo "kill -9 $R2 at delay $D; r2 parts by disk at kill: $($Q2 -q "SELECT disk_name, count() FROM system.parts WHERE active AND database='k10m' AND table='t$N' GROUP BY disk_name" 2>&1 | tr '\n' ' ')"
kill -9 $R2
wait
touch $B/srv2/go
for i in $(seq 1 60); do sleep 2; $Q2 -q "select 1" >/dev/null 2>&1 && break; done
sleep 5
$Q2 -q "SYSTEM SYNC REPLICA $T LIGHTWEIGHT" 2>&1 | head -2
sleep 5
echo "after restart: r1 $($Q1 -q "SELECT count(), uniqExact(id), count(DISTINCT _part) FROM $T") r2 $($Q2 -q "SELECT count(), uniqExact(id), count(DISTINCT _part) FROM $T")"
echo "r2 active parts by disk: $($Q2 -q "SELECT disk_name, count() FROM system.parts WHERE active AND database='k10m' AND table='t$N' GROUP BY disk_name" | tr '\n' ' ')"
echo "r2 queue: $($Q2 -q "SELECT count(), max(num_tries), any(last_exception) FROM system.replication_queue WHERE table='t$N'" | cut -c1-300)"
