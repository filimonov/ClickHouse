#!/bin/bash
# finish.sh NAME PORT_BASE : pull the profile of a stand, stop its harness (exact PID), remove the stand with volumes.
set -u
NAME=$1; BASE=$2
W=${GCB_WORK:?set GCB_WORK to a work directory}
G=$(cd "$(dirname "$0")" && pwd)
D=$W/runs/$NAME
mkdir -p $W/profiles; cd $W/profiles
touch $D/collect/stop
python3 $G/pull.py $NAME $((BASE+11)) $((BASE+21)) 2>&1 | cut -c1-80
python3 $G/render.py $NAME > $NAME.txt 2>&1
python3 $G/idle.py $NAME $((BASE+11)) $((BASE+21)) > $NAME.idle.txt 2>&1
for p in $((BASE+11)) $((BASE+21)); do
  curl -s --max-time 120 "http://127.0.0.1:$p/" --data-binary "SELECT * FROM system.cas_gc_log FORMAT JSONEachRow" > $D/cas_gc_log_$p.jsonl
  curl -s --max-time 120 "http://127.0.0.1:$p/" --data-binary "SELECT event, value FROM system.events FORMAT TSV" > $D/events_$p.tsv
done
for p in $((BASE+11)) $((BASE+21)); do $G/gcstacks.sh $NAME $p; $G/tracedump.sh $NAME $p; done
PID=$(ps -eo pid,args | awk -v n="gcb-$NAME " '/soak\.run/ && index($0, "--project " n) {print $1}' | head -n 1)
if [ -n "$PID" ]; then kill $PID; echo "harness $PID stopped"; sleep 3; fi
docker compose -p gcb-$NAME down -v --remove-orphans > $D/down.log 2>&1; echo "down rc=$? ($NAME)"
