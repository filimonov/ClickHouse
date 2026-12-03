#!/usr/bin/env python3
"""Render xstore/<name>.json as text. Usage: render.py NAME [NAME...]"""
import json, sys, os, collections

HERE = os.path.join(os.environ["GCB_WORK"], "profiles")
PE_SHOW = ["S3HeadObject", "S3GetObject", "S3ListObjects", "S3PutObject", "S3DeleteObjects", "S3ReadMicroseconds", "S3WriteMicroseconds",
           "S3HeadObjectMicroseconds", "CASGCReadAheadHit", "CASGCReadAheadMiss", "LocalThreadPoolJobs"]


def addpe(a, b):
    for k, v in (b or {}).items():
        a[k] += int(v)


def f(x, n=0):
    return f"{float(x):,.{n}f}"


for name in sys.argv[1:]:
    d = json.load(open(os.path.join(HERE, name + ".json")))
    S = list(d["servers"].values())
    print(f"\n################ {name}")
    # rounds
    R = collections.defaultdict(lambda: collections.Counter())
    for s in S:
        for r in s["rounds"]:
            for k in ("n", "s", "condemned", "bodies", "manifests", "confirmed", "body_failed", "n_work", "s_work"):
                R[r["outcome"]][k] += float(r[k])
            R[r["outcome"]]["max_s"] = max(R[r["outcome"]]["max_s"], float(r["max_s"]))
    print("rounds: outcome n total_s max_s | n_work s_work condemned bodies manifests")
    for o, c in R.items():
        print(f"  {o:11s} {f(c['n']):>6} {f(c['s']):>8} {f(c['max_s']):>6} | {f(c['n_work']):>5} {f(c['s_work']):>8} {f(c['condemned']):>9} {f(c['bodies']):>9} {f(c['manifests']):>8}")
    suc = R.get("Success", collections.Counter())
    cond, bodies, man = suc["condemned"], suc["bodies"], suc["manifests"]
    if cond:
        print(f"  work-round s per 1000 condemned: {suc['s_work']/cond*1000:.1f}")
    # phases
    P = collections.defaultdict(lambda: {"n": 0, "s": 0.0, "max": 0.0, "pe": collections.Counter()})
    for s in S:
        for r in s["phases"]:
            key = (r["outcome"], r["phase"])
            P[key]["n"] += int(r["n"]); P[key]["s"] += float(r["s"]); P[key]["max"] = max(P[key]["max"], float(r["max_s"])); addpe(P[key]["pe"], r["pe"])
    for o in ("Success", "Aborted", "Failed", "Deferred"):
        tot = sum(v["s"] for (oo, _), v in P.items() if oo == o)
        if not tot:
            continue
        print(f"phases of {o} rounds, total {f(tot)} s: phase s share max_s | round-thread HEAD GET LIST PUT DelObj  read_s write_s  io_share | RA hit/miss poolJobs")
        for (oo, ph), v in sorted(P.items(), key=lambda kv: -kv[1]["s"]):
            if oo != o or v["s"] < 0.005 * tot:
                continue
            pe = v["pe"]; rs = pe["S3ReadMicroseconds"] / 1e6; ws = pe["S3WriteMicroseconds"] / 1e6
            print(f"  {ph:20s} {f(v['s']):>8} {100*v['s']/tot:5.1f}% {f(v['max']):>6} | {f(pe['S3HeadObject']):>9} {f(pe['S3GetObject']):>8} {f(pe['S3ListObjects']):>7} {f(pe['S3PutObject']):>7} {f(pe['S3DeleteObjects']):>6} {f(rs):>7} {f(ws):>7} {100*(rs+ws)/max(v['s'],1e-9):5.0f}% | {f(pe['CASGCReadAheadHit'])}/{f(pe['CASGCReadAheadMiss'])} {f(pe['LocalThreadPoolJobs'])}")
    # round-thread CAS counters over Success rounds
    pe = collections.Counter()
    for s in S:
        for r in s["round_pe"]:
            if r["outcome"] == "Success":
                addpe(pe, r["pe"])
    print("round-thread counters, Success rounds:", {k: v for k, v in sorted(pe.items()) if v and not k.endswith("Microseconds")})
    # phase x blob
    PL = collections.Counter()
    for s in S:
        for r in s["phase_long"]:
            PL[r["phase"]] += float(r["s"])
    X = collections.defaultdict(lambda: collections.Counter())
    for s in S:
        for r in s["phase_x_blob"]:
            k = (r["phase"], r["thr"], r["cat"], r["et"], r["err"])
            X[k]["n"] += int(r["n"]); X[k]["el"] += float(r["el_s"]); X[k]["p50w"] += float(r["p50_ms"]) * int(r["n"]); X[k]["p99"] = max(X[k]["p99"], float(r["p99_ms"]))
    print("requests inside phases (background, blob_storage_log): phase[wall s] thread cat type err | n  per_s  p50_ms p99_ms  busy_threads(=elapsed/wall)")
    for ph, wall in sorted(PL.items(), key=lambda kv: -kv[1]):
        rows = [(k, v) for k, v in X.items() if k[0] == ph and (k[1] == "ThreadPool" or k[1].startswith("CasGc"))]
        rows.sort(key=lambda kv: -kv[1]["n"])
        shown = 0
        for k, v in rows:
            if v["n"] < 50:
                continue
            if shown >= 7:
                break
            shown += 1
            print(f"  {ph+'['+f(wall)+']':28s} {k[1]:16s} {k[2]:15s} {k[3]:22s} {k[4]:8s} | {f(v['n']):>10} {v['n']/wall:8.1f} {v['p50w']/v['n']:7.1f} {v['p99']:8.0f} {v['el']/wall:6.2f}")
    # whole-run request budget
    A = collections.defaultdict(lambda: collections.Counter())
    for s in S:
        for r in s["blob_all"]:
            k = (r["cat"], r["et"], "bg" if int(r["bg"]) else "query", r["thr"], r["err"])
            A[k]["n"] += int(r["n"]); A[k]["el"] += float(r["el_s"]); A[k]["p50w"] += float(r["p50_ms"]) * int(r["n"])
    tot = sum(v["n"] for v in A.values())
    print(f"whole-run PUT/DELETE/GET budget ({f(tot)} logged): cat type who thread err | n share p50_ms")
    for k, v in sorted(A.items(), key=lambda kv: -kv[1]["n"])[:28]:
        print(f"  {k[0]:15s} {k[1]:22s} {k[2]:5s} {k[3]:18s} {k[4]:8s} | {f(v['n']):>10} {100*v['n']/tot:5.1f}% {v['p50w']/v['n']:7.1f}")
    # writer side
    for s in S[:1]:
        pass
    ins = collections.Counter(); ipe = collections.Counter(); w = 0
    for s in S:
        for r in s["inserts"]:
            n = int(r["n"]); ins["n"] += n; ins["failed"] += int(r["failed"]); w += float(r["avg_ms"] or 0) * n; ins["p99"] = max(ins["p99"], float(r["p99_ms"] or 0)); addpe(ipe, r["pe"])
    if ins["n"]:
        n = ins["n"]
        print(f"inserts: n={n} failed={ins['failed']} avg_ms={w/n:.0f} max_p99_ms={ins['p99']:.0f}; per insert: " + ", ".join(
            f"{k}={ipe[k]/n:.2f}" for k in sorted(ipe) if ipe[k] / n >= 0.05 and not k.endswith(("Microseconds", "Bytes")) and k != "LocalThreadPoolJobs"))
    for kind in ("MergeParts", "MutatePart", "DownloadPart", "NewPart", "RemovePart"):
        c = collections.Counter(); n = 0
        for s in S:
            for r in s["parts"]:
                if r["event_type"] == kind:
                    n += int(r["n"]); addpe(c, r["pe"])
        if n:
            print(f"part_log {kind}: n={n}; per event: " + ", ".join(f"{k}={c[k]/n:.2f}" for k in sorted(c) if c[k] / n >= 0.05 and not k.endswith(("Microseconds", "Bytes")) and k != "LocalThreadPoolJobs"))
