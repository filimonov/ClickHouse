"""t3.py LABEL...: per-round condemn/intent-confirm/body-delete counters of scenario runs. Run from the output directory."""
import csv,os,sys
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import extract as X
csv.field_size_limit(10**9)
E=["CASGCGet","CASGCHead","CASBlobIntentPut","CASGCOverwrite","CASGCDelete","DiskS3GetObject","CASOtherGet","CASRefEmittedEdges","CASGCIntentUnconfirmedCarry"]
for l in sys.argv[1:]:
    print("\n##",l); print("| node | time | round | trigger | condemned | intent confirmed | bodies deleted | dur ms | "+" | ".join(E)+" |"); print("|"+"---|"*(8+len(E)))
    tot=dict.fromkeys(E+["cond","grad","red"],0); 
    for n in ("ch1","ch2"):
        for r in csv.DictReader(open(f"runs/{l}/raw/gc_log_ca-soak-{n}-1.tsv"),delimiter="\t",quoting=csv.QUOTE_NONE):
            if r["event_type"]!="RoundFinish" or int(r["duration_microseconds"] or 0)<20000: continue
            p=X.pe(r["ProfileEvents"])
            print(f"| {n} | {r['event_time'][11:]} | {r['round_number']} | {r['trigger']} | {r['blobs_condemned']} | {r['blobs_scheduled_for_deletion']} | {r['blob_deletes_answered']} | {int(r['duration_microseconds'])//1000} | "+" | ".join(str(p.get(e,0)) for e in E)+" |")
            for e in E: tot[e]+=p.get(e,0)
            tot["cond"]+=int(r["blobs_condemned"]); tot["grad"]+=int(r["blobs_scheduled_for_deletion"]); tot["red"]+=int(r["blob_deletes_answered"])
    print("TOTAL",tot)
