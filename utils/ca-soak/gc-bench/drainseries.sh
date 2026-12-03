#!/bin/bash
# drainseries.sh SERIES STORE PORT_BASE BLOBS LABEL=BINARY[:CONFIG[+CONFIG...]] ...
# Drain benches one after another on one store. BINARY is a path to a `clickhouse` binary. CONFIG names a file
# `prof/CONFIG.xml` mounted into both servers' `config.d` (for example `conc48`, `global_profiler`).
# DRAIN_ARGS is passed to drainbench.py (for example `--mixed`).
SERIES=$1; STORE=$2; BASE=$3; BLOBS=$4; shift 4
W=${GCB_WORK:?set GCB_WORK to a work directory}
G=$(cd "$(dirname "$0")" && pwd)

for cfg in "$@"; do
  label=${cfg%%=*}; rest=${cfg#*=}; binary=${rest%%:*}; extra=""
  name=$SERIES-$STORE-$label
  mkdir -p $W/runs/$name
  if [ "$rest" != "$binary" ]; then
    extra=$W/runs/$name/extra.compose.yml
    { echo "services:"
      for s in ch1 ch2; do
        echo "  $s:"; echo "    volumes:"
        for x in $(echo "${rest#*:}" | tr '+' ' '); do echo "      - $G/prof/$x.xml:/etc/clickhouse-server/config.d/zz_$x.xml:ro"; done
      done; } > $extra
  fi
  $G/standup.sh $name $STORE $binary $BASE $extra
  python3 $G/drainbench.py $name $BASE $BLOBS --timeout 2400 ${DRAIN_ARGS:-} > $W/runs/$name/drain.out 2>&1
  $G/finish.sh $name $BASE > $W/runs/$name/finish.out 2>&1
done
echo done > $W/runs/$SERIES-$STORE.done
