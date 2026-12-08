#!/usr/bin/env python3
"""summ.py NAME... : totals, phase shares and `ReduceBlobReferences` waits from runs/NAME/cas_gc_log_*.jsonl"""
import json,glob,collections,sys,os
R=os.environ['GCB_WORK']+'/runs/'
for n in sys.argv[1:]:
    m={}; tot=collections.Counter(); ph=collections.Counter(); first=None; last=None; lastdel=None
    for f in glob.glob(R+n+'/cas_gc_log_*.jsonl'):
        for l in open(f):
            r=json.loads(l)
            if r['event_type']=='PhaseFinish':
                ph[r['phase']]+=int(r['duration_microseconds'])/1e6
                if r['phase']=='ReduceBlobReferences':
                    for k,v in r['phase_metrics'].items(): m[k]=m.get(k,0)+int(v)
            if r['event_type']=='RoundFinish' and r['status']=='Ok':
                for k in ('blobs_condemned','blob_deletes_answered','duration_microseconds'): tot[k]+=int(r[k])
                if int(r['blobs_condemned']) and not first: first=r['event_time']
                if int(r['blobs_condemned']): last=r['event_time']
                if int(r['blob_deletes_answered']): lastdel=r['event_time']
    t=sum(ph.values()) or 1; c=max(tot['blobs_condemned'],1)
    dur_ms=tot['duration_microseconds']/1000
    print(f"{n}: condemned {tot['blobs_condemned']} deleted {tot['blob_deletes_answered']} rounds_s {dur_ms/1000:.0f} per1000 {dur_ms/c:.1f}s | first condemn {first} last condemn {last} last delete {lastdel}")
    print('   phases: '+', '.join(f'{k} {v:.0f}s {100*v/t:.0f}%' for k,v in ph.most_common(7)))
    if not m:
        print('   ReduceBlobReferences: no phase row')
        continue
    def heads(f):
        # A `KeyError` here means the server no longer publishes the key: fix the reader, do not default it.
        return (f"{f} {m[f+'_wait_microseconds']/1e6:.0f}s (ahead {m[f+'_reads_ahead']}, used {m[f+'_reads_ahead_used']}, "
                f"inline {m[f+'_reads_inline']})")
    print(f"   ReduceBlobReferences waits: {heads('pending_head')}, {heads('candidate_head')}")
