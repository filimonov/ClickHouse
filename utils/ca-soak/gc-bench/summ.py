#!/usr/bin/env python3
"""summ.py NAME... : totals, phase shares and `ReduceBlobReferences` waits from runs/NAME/cas_gc_log_*.jsonl"""
import json,glob,collections,sys,os
R=os.environ['GCB_WORK']+'/runs/'
for n in sys.argv[1:]:
    m=collections.Counter(); tot=collections.Counter(); ph=collections.Counter(); first=None; last=None; lastdel=None
    for f in glob.glob(R+n+'/cas_gc_log_*.jsonl'):
        for l in open(f):
            r=json.loads(l)
            if r['event_type']=='PhaseFinish':
                ph[r['phase']]+=int(r['duration_microseconds'])/1e6
                if r['phase']=='ReduceBlobReferences':
                    for k,v in r['phase_metrics'].items(): m[k]+=int(v)
            if r['event_type']=='RoundFinish' and r['status']=='Ok':
                for k in ('blobs_condemned','blob_deletes_answered','duration_microseconds'): tot[k]+=int(r[k])
                if int(r['blobs_condemned']) and not first: first=r['event_time']
                if int(r['blobs_condemned']): last=r['event_time']
                if int(r['blob_deletes_answered']): lastdel=r['event_time']
    t=sum(ph.values()) or 1; c=max(tot['blobs_condemned'],1)
    dur_ms=tot['duration_microseconds']/1000
    print(f"{n}: condemned {tot['blobs_condemned']} deleted {tot['blob_deletes_answered']} rounds_s {dur_ms/1000:.0f} per1000 {dur_ms/c:.1f}s | first condemn {first} last condemn {last} last delete {lastdel}")
    print('   phases: '+', '.join(f'{k} {v:.0f}s {100*v/t:.0f}%' for k,v in ph.most_common(7)))
    w=lambda k:m[k]/1e6
    print(f"   ReduceBlobReferences waits: pending_head {w('pending_head_wait_microseconds'):.0f}s (awaited {m['pending_head_takes_waited']}/{m['pending_head_takes']}, at settle {m['pending_head_unhinted']}), candidate {w('candidate_head_wait_microseconds'):.0f}s (awaited {m['candidate_head_takes_waited']}/{m['candidate_head_takes']}, discarded {m['candidate_head_discarded']}), creates {w('intent_create_wait_microseconds'):.0f}s (awaited {m['intent_creates_waited']}), discard {w('discarded_head_wait_microseconds'):.0f}s")
