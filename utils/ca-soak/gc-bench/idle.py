#!/usr/bin/env python3
"""Cost of rounds without work. Usage: idle.py NAME PORT..."""
import json, sys, urllib.request, collections
name, ports = sys.argv[1], sys.argv[2:]
def q(port, sql):
    req = urllib.request.Request(f"http://127.0.0.1:{port}/?max_execution_time=600", data=(sql + " FORMAT JSON").encode())
    try:
        return json.loads(urllib.request.urlopen(req, timeout=600).read())["data"]
    except Exception as e:
        print("!!", port, e.read().decode()[:200] if hasattr(e, "read") else e); return []
KIND = "multiIf(o='NotALeader','follower', o='Deferred','deferred', o='Success' AND w=0,'empty_fold', o='Success','work', o)"
# The old outcome names, derived from `status` and `error_code` of a `RoundFinish` row; a `Failed` round with a
# transient code is `Aborted`.
OUTCOME = ("multiIf(status = 'Ok', 'Success', status = 'NotLeader', 'NotALeader', status = 'TooFewChanges', 'Deferred', "
           "status = 'Cancelled', 'Stopped', status = 'Failed' AND errorCodeToName(error_code) IN "
           "('S3_ERROR', 'NETWORK_ERROR', 'ABORTED', 'TIMEOUT_EXCEEDED', 'SOCKET_TIMEOUT', 'MEMORY_LIMIT_EXCEEDED'), 'Aborted', "
           "'Error')")
R = ("r AS (SELECT gc_round_attempt_id, anyIf(" + OUTCOME + ", event_type='RoundFinish') o, "
     "maxIf(blobs_newly_condemned + blob_deletes_answered + manifests_deleted + blobs_scheduled_for_deletion, event_type='RoundFinish') w, "
     "maxIf(duration_microseconds, event_type='RoundFinish') d FROM system.cas_gc_log GROUP BY gc_round_attempt_id)")
tot = collections.defaultdict(lambda: {"n": 0, "s": 0.0, "pe": collections.Counter()})
ph = collections.defaultdict(lambda: {"s": 0.0, "pe": collections.Counter()})
hb = collections.Counter(); span = 0
for p in ports:
    for r in q(p, f"WITH {R} SELECT {KIND} k, count() n, sum(d)/1e6 s, sumMap(ProfileEvents) pe FROM system.cas_gc_log g INNER JOIN r USING gc_round_attempt_id WHERE event_type='RoundFinish' GROUP BY k"):
        t = tot[r["k"]]; t["n"] += int(r["n"]); t["s"] += float(r["s"])
        for k, v in r["pe"].items(): t["pe"][k] += int(v)
    for r in q(p, f"WITH {R} SELECT {KIND} k, phase, sum(duration_microseconds)/1e6 s, sumMap(ProfileEvents) pe FROM system.cas_gc_log g INNER JOIN r USING gc_round_attempt_id WHERE event_type='PhaseFinish' GROUP BY k, phase"):
        t = ph[(r["k"], r["phase"])]; t["s"] += float(r["s"])
        for k, v in r["pe"].items(): t["pe"][k] += int(v)
    for r in q(p, "SELECT replaceRegexpAll(thread_name,'[0-9]+','') thr, event_type et, replaceRegexpAll(replaceRegexpAll(remote_path, '^.*soak_pool/', ''), '[0-9a-f]{8,}|[0-9]{2,}', 'N') path, count() c, dateDiff('second', min(event_time), max(event_time)) sp FROM system.blob_storage_log WHERE query_id='' AND (remote_path LIKE '%/gc/hb%' OR remote_path LIKE '%/gc/state%' OR remote_path LIKE '%/mount' OR remote_path LIKE '%/gc/maintenance%') GROUP BY ALL"):
        hb[(r["thr"], r["et"], r["path"])] += int(r["c"]); span = max(span, int(r["sp"]))
print(f"\n######## {name}")
S = lambda pe, k: pe.get(k, 0)
for k, t in tot.items():
    n = t["n"]; pe = t["pe"]
    print(f"{k:10s} n={n:5d} avg_s={t['s']/n:6.2f} | per round: GET={S(pe,'S3GetObject')/n:5.1f} HEAD={S(pe,'S3HeadObject')/n:4.1f} LIST={S(pe,'S3ListObjects')/n:4.1f} PUT={S(pe,'S3PutObject')/n:4.1f} DelObj={S(pe,'S3DeleteObjects')/n:4.1f} io_s={(S(pe,'S3ReadMicroseconds')+S(pe,'S3WriteMicroseconds'))/1e6/n:5.2f}")
    if k in ("deferred", "empty_fold", "follower"):
        for (kk, phn), v in sorted(ph.items(), key=lambda kv: -kv[1]["s"]):
            if kk != k or v["s"] / n < 0.0005: continue
            p2 = v["pe"]
            cas = {a: round(b / n, 2) for a, b in p2.items() if a.startswith("CAS") and b / n >= 0.05}
            print(f"     {phn:20s} {1000*v['s']/n:7.1f} ms  GET={S(p2,'S3GetObject')/n:4.1f} HEAD={S(p2,'S3HeadObject')/n:4.1f} LIST={S(p2,'S3ListObjects')/n:4.1f} PUT={S(p2,'S3PutObject')/n:4.1f}  {cas}")
print(f"service objects, span {span} s (both servers):")
for k, c in sorted(hb.items(), key=lambda kv: -kv[1])[:10]:
    print(f"   {k[0]:16s} {k[1]:8s} {k[2]:40s} {c:7d}  one per {span/c:5.1f} s")
