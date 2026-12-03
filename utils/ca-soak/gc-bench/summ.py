#!/usr/bin/env python3
"""summ.py NAME... : totals, phase shares and fold_reduce waits from runs/NAME/cas_gc_log_*.jsonl"""
import json,glob,collections,sys,os
R=os.environ['GCB_WORK']+'/runs/'
for n in sys.argv[1:]:
    m=collections.Counter(); tot=collections.Counter(); ph=collections.Counter(); first=None; last=None; lastdel=None
    for f in glob.glob(R+n+'/cas_gc_log_*.jsonl'):
        for l in open(f):
            r=json.loads(l)
            if r['event_type']=='Phase':
                ph[r['phase']]+=int(r['phase_duration_microseconds'])/1e6
                if r['phase']=='fold_reduce':
                    for k,v in r['phase_metrics'].items(): m[k]+=int(v)
            if r['event_type']=='Finish' and r['outcome']=='Success':
                for k in ('entries_condemned','entries_bodies_deleted','duration_ms'): tot[k]+=int(r[k])
                if int(r['entries_condemned']) and not first: first=r['event_time']
                if int(r['entries_condemned']): last=r['event_time']
                if int(r['entries_bodies_deleted']): lastdel=r['event_time']
    t=sum(ph.values()) or 1; c=max(tot['entries_condemned'],1)
    print(f"{n}: condemned {tot['entries_condemned']} deleted {tot['entries_bodies_deleted']} rounds_s {tot['duration_ms']/1000:.0f} per1000 {tot['duration_ms']/c:.1f}s | first condemn {first} last condemn {last} last delete {lastdel}")
    print('   phases: '+', '.join(f'{k} {v:.0f}s {100*v/t:.0f}%' for k,v in ph.most_common(7)))
    w=lambda k:m[k]/1e6
    print(f"   fold_reduce waits: pending_head {w('pending_head_wait_us'):.0f}s (awaited {m['pending_head_awaited']}/{m['pending_head_takes']}, at settle {m['pending_head_hinted_at_settle']}), candidate {w('candidate_head_wait_us'):.0f}s (awaited {m['candidate_head_awaited']}/{m['candidate_head_takes']}, discarded {m['candidate_head_discarded']}), creates {w('intent_create_wait_us'):.0f}s (awaited {m['intent_creates_awaited']}), discard {w('head_discard_wait_us'):.0f}s")
