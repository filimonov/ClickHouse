#!/bin/bash
# drainres.sh PATTERN... : one line per drain.json under runs/, then the last log line of unfinished runs.
W=${GCB_WORK:?set GCB_WORK to a work directory}
G=$(cd "$(dirname "$0")" && pwd)

for pat in "$@"; do for d in $W/runs/$pat/; do
  if [ -e $d/drain.json ]; then python3 -c "
import json;d=json.load(open('$d/drain.json'));print('%-18s blobs %6d deleted %6d rounds %2d rounds_s %6.1f  %5.0f blobs/round-s %s'%(d['name'],d['condemned'],d['bodies_deleted'],d['rounds_success'],d['round_seconds'],d['bodies_deleted']/max(d['round_seconds'],1),'TIMEOUT' if d['timed_out'] else ''))"
  else echo "$(basename $d): $(tail -n 1 $d/drain.log 2>/dev/null | cut -c1-110)"; fi; done; done
