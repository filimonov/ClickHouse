"""t3.py LABEL...: per-round condemn/intent-confirm/body-delete counters of scenario runs. Run from the output directory."""
import csv,os,sys
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import extract as X
csv.field_size_limit(10**9)
E=["DiskS3GetObject","CASBlobsDeleted","CASManifestsDeleted"]
M=["ref_log_reads_ahead","ref_log_reads_inline","manifest_reads_ahead","manifest_reads_inline","ref_logs_applied"]   # phase_metrics sums
for l in sys.argv[1:]:
    print("\n##",l); print("| node | time | round | trigger | condemned | intent confirmed | bodies deleted | dur ms | "+" | ".join(E+M)+" |"); print("|"+"---|"*(8+len(E)+len(M)))
    tot=dict.fromkeys(E+M+["cond","grad","red"],0); 
    for n in ("ch1","ch2"):
        rows=list(csv.DictReader(open(f"runs/{l}/raw/gc_log_ca-soak-{n}-1.tsv"),delimiter="\t",quoting=csv.QUOTE_NONE))
        phases_of={}
        for r in rows:
            if r["event_type"]=="PhaseFinish": phases_of.setdefault(r["gc_round_attempt_id"] or r["gc_id"],[]).append(r)
        for r in rows:
            if r["event_type"]!="RoundFinish" or int(r["duration_microseconds"] or 0)<20000: continue
            p=X.pe(r["ProfileEvents"])
            rm=X.round_metrics(phases_of[r["gc_round_attempt_id"] or r["gc_id"]])
            print(f"| {n} | {r['event_time'][11:]} | {r['gc_round_number']} | {r['trigger']} | {r['blobs_newly_condemned']} | {r['blobs_scheduled_for_deletion']} | {r['blob_deletes_answered']} | {int(r['duration_microseconds'])//1000} | "+" | ".join([str(p.get(e,0)) for e in E]+[str(rm[k]) for k in M])+" |")
            for e in E: tot[e]+=p.get(e,0)
            for k in M: tot[k]+=rm[k]
            tot["cond"]+=int(r["blobs_newly_condemned"]); tot["grad"]+=int(r["blobs_scheduled_for_deletion"]); tot["red"]+=int(r["blob_deletes_answered"])
    print("TOTAL",tot)
