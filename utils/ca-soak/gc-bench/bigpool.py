#!/usr/bin/env python3
"""Large-pool scenarios for GC on a stand brought up by standup.sh (store `rustfs`).

Usage: bigpool.py NAME PORT_BASE --tables T --parts P [--delay-ms D] [--steps a,b,...]
Writes $GCB_WORK/runs/NAME/bigpool.jsonl (one record per GC round) and bigpool.log.

GC is stopped on both servers; every round is a manual `SYSTEM CAS GC RUN ca`. The load runs without delay; the
delay (tc netem on the store container's egress, so it is added to every answer) is armed before the first round.

Steps, in order:
  build     T tables x P single-part inserts of unique wide parts (about 14 blobs each), merges stopped
  first     rounds until one condemns nothing and reports a complete frontier: the first pass over a large live pool
  idle      3 rounds with nothing changed
  small     drop 10 parts of one table, then rounds until their blobs are deleted
  restart   restart both servers, then 2 rounds: the cold start of a GC leader
  droptab   DROP 1/3 of the tables, then rounds until nothing is condemned or deleted any more
  backlog   TRUNCATE every remaining table, then rounds until the backlog is gone
"""
import argparse, json, os, subprocess, sys, time, urllib.request, concurrent.futures as cf

ap = argparse.ArgumentParser()
ap.add_argument("name"); ap.add_argument("base", type=int)
ap.add_argument("--tables", type=int, default=300); ap.add_argument("--parts", type=int, default=100)
ap.add_argument("--delay-ms", type=int, default=0)
ap.add_argument("--steps", default="build,first,idle,small,restart,droptab,backlog")
ap.add_argument("--threads", type=int, default=16)
ap.add_argument("--max-rounds", type=int, default=40)
ap.add_argument("--idle-rounds", type=int, default=3)
ap.add_argument("--bgidle-seconds", type=int, default=300)
a = ap.parse_args()
W = os.environ["GCB_WORK"]
D = f"{W}/runs/{a.name}"
P1, P2 = a.base + 11, a.base + 21
STORE = f"gcb-{a.name}-rustfs1-1"
SERVERS = [f"gcb-{a.name}-ch1-1", f"gcb-{a.name}-ch2-1"]
NETEM_IMAGE = os.environ.get("GCB_NETEM_IMAGE", "series-measure-fault-tools:local")


def q(port, sql, timeout=7200):
    req = urllib.request.Request(f"http://127.0.0.1:{port}/?wait_end_of_query=1", data=sql.encode())
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode().strip()


def tryq(port, sql, timeout=7200):
    try:
        return q(port, sql, timeout)
    except Exception as e:  # noqa
        return "ERR " + (e.read().decode()[:300] if hasattr(e, "read") else str(e))


def log(msg):
    line = time.strftime("%H:%M:%S ") + msg
    print(line, flush=True)
    open(f"{D}/bigpool.log", "a").write(line + "\n")


def netem(op, ms=0):
    cmd = {"add": f"tc qdisc add dev eth0 root netem delay {ms}ms limit 100000", "del": "tc qdisc del dev eth0 root"}[op]
    r = subprocess.run(["docker", "run", "--rm", "--net", f"container:{STORE}", "--cap-add", "NET_ADMIN", "--entrypoint", "sh",
                        NETEM_IMAGE, "-c", cmd], capture_output=True, text=True)
    log(f"netem {op} {ms} ms: rc={r.returncode} {r.stderr.strip()[:120]}")


def wait_ready():
    for p in (P1, P2):
        for _ in range(300):
            if tryq(p, "SELECT 1", 5) == "1":
                break
            time.sleep(2)
        else:
            sys.exit(f"server on {p} not ready")


def rss_gb():
    out = []
    for p in (P1, P2):
        v = tryq(p, "SELECT value FROM system.asynchronous_metrics WHERE metric = 'MemoryResident'", 20)
        out.append(round(float(v) / 2**30, 2) if not v.startswith("ERR") else None)
    return out


# The old round outcome names, derived from `status` and `error_code` of a `RoundFinish` row; a `Failed` round
# with a transient code is `Aborted`.
OUTCOME_SQL = ("multiIf(status = 'Ok', 'Success', status = 'NotLeader', 'NotALeader', status = 'TooFewChanges', 'Deferred', "
               "status = 'Cancelled', 'Stopped', status = 'Failed' AND errorCodeToName(error_code) IN "
               "('S3_ERROR', 'NETWORK_ERROR', 'ABORTED', 'TIMEOUT_EXCEEDED', 'SOCKET_TIMEOUT', 'MEMORY_LIMIT_EXCEEDED'), 'Aborted', "
               "'Error')")
ROUND_SQL = f"""
WITH (SELECT max(event_time_microseconds) FROM system.cas_gc_log WHERE event_type = 'RoundStart' AND trigger = 'Manual') AS t0
SELECT
  (SELECT ({OUTCOME_SQL}, duration_microseconds, blobs_condemned, blob_deletes_answered, manifests_deleted, gc_round_number, error,
           ProfileEvents['S3GetObject'], ProfileEvents['S3HeadObject'], ProfileEvents['S3ListObjects'], ProfileEvents['S3PutObject'])
   FROM system.cas_gc_log WHERE event_type = 'RoundFinish' AND trigger = 'Manual' AND event_time_microseconds >= t0
   ORDER BY event_time_microseconds DESC LIMIT 1) AS fin,
  (SELECT groupArray((phase, duration_microseconds, toString(phase_metrics))) FROM system.cas_gc_log
   WHERE event_type = 'PhaseFinish' AND event_time_microseconds >= t0) AS phases,
  (SELECT (count(), sumIf(data_size, data_size != 18446744073709551615), countIf(event_type = 'Upload'), countIf(event_type = 'Delete'),
           countIf(event_type = 'Read'), sumIf(data_size, event_type = 'Upload' AND remote_path LIKE '%/gc/gen/%'))
   FROM system.blob_storage_log WHERE query_id IN (SELECT query_id FROM system.query_log WHERE query LIKE 'SYSTEM CAS GC RUN%' AND event_time_microseconds >= t0) OR (query_id = '' AND event_time_microseconds >= t0)) AS blob
FORMAT JSONEachRow"""


def gc_round(step, n):
    """One manual round on each server. Returns the record of the server that did the work."""
    best = None
    wall0 = time.time()
    for p in (P1, P2):
        t = time.time()
        r = tryq(p, "SYSTEM CAS GC RUN ca")
        tryq(p, "SYSTEM FLUSH LOGS cas_gc_log, blob_storage_log, query_log", 600)
        row = tryq(p, ROUND_SQL, 600)
        try:
            rec = json.loads(row)
        except Exception:
            log(f"round on {p}: no record: {r[:200]} / {row[:200]}")
            continue
        fin = rec["fin"]
        cur = {"step": step, "n": n, "port": p, "wall_s": round(time.time() - t, 2), "outcome": fin[0], "duration_s": fin[1] / 1e6,
               "condemned": int(fin[2]), "deleted": int(fin[3]), "manifests_deleted": int(fin[4]), "round": None if fin[5] is None else int(fin[5]), "error": fin[6][:200],
               "rt_get": int(fin[7]), "rt_head": int(fin[8]), "rt_list": int(fin[9]), "rt_put": int(fin[10]),
               "phases": {ph[0]: round(int(ph[1]) / 1e6, 2) for ph in rec["phases"]},
               "metrics": {ph[0]: ph[2] for ph in rec["phases"] if ph[0] in ("ReduceBlobReferences", "ReadRefChanges", "PlanFold", "DeleteRemovedNamespaceObjects", "DeleteScheduledBlobs")},
               "blob_requests": int(rec["blob"][0]), "blob_bytes": int(rec["blob"][1]), "uploads": int(rec["blob"][2]), "deletes": int(rec["blob"][3]),
               "reads": int(rec["blob"][4]), "gc_gen_upload_bytes": int(rec["blob"][5])}
        if fin[0] != "NotALeader" and (best is None or cur["duration_s"] > best["duration_s"]):
            best = cur
    if best is None:
        return None
    best["rss_gb"] = rss_gb()
    best["both_wall_s"] = round(time.time() - wall0, 2)
    open(f"{D}/bigpool.jsonl", "a").write(json.dumps(best) + "\n")
    top = sorted(best["phases"].items(), key=lambda kv: -kv[1])[:4]
    log(f"{step} #{n}: {best['outcome']} {best['duration_s']:.1f}s condemned {best['condemned']} deleted {best['deleted']} "
        f"rt GET/HEAD/LIST/PUT {best['rt_get']}/{best['rt_head']}/{best['rt_list']}/{best['rt_put']} "
        f"logged req {best['blob_requests']} gen-upload {best['gc_gen_upload_bytes'] / 2**20:.1f} MiB rss {best['rss_gb']} top {top}")
    return best


def rounds_until_quiet(step, need_quiet=2):
    quiet = 0
    for n in range(1, a.max_rounds + 1):
        r = gc_round(step, n)
        if r is None:
            break
        if r["outcome"] not in ("Success", "Deferred"):
            log(f"{step}: round ended {r['outcome']}: {r['error']}")
        if r["condemned"] == 0 and r["deleted"] == 0 and r["manifests_deleted"] == 0 and r["outcome"] in ("Success", "Deferred"):
            quiet += 1
            if quiet >= need_quiet:
                return
        else:
            quiet = 0
    log(f"{step}: stopped after {a.max_rounds} rounds")


def wait_parts_gone():
    for _ in range(1800):
        if int(q(P1, "SELECT count() FROM system.parts WHERE database = 'big' AND NOT active")) == 0:
            return
        time.sleep(2)


steps = a.steps.split(",")
wait_ready()
for p in (P1, P2):
    log(f"GC STOP on {p}: " + tryq(p, "SYSTEM CAS GC STOP ca"))
cols = ", ".join(f"c{i} String CODEC(NONE)" for i in range(12))
sel = ", ".join(f"repeat(hex(sipHash128({{seed}}, number, {c})), 16)" for c in range(12))

if "build" in steps:
    q(P1, "CREATE DATABASE IF NOT EXISTS big")
    t0 = time.time()

    def mk(t):
        q(P1, f"""CREATE TABLE IF NOT EXISTS big.t{t} (k UInt64, {cols}) ENGINE = MergeTree ORDER BY k
                  SETTINGS storage_policy = 'ca', old_parts_lifetime = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
                           parts_to_throw_insert = 10000000, parts_to_delay_insert = 10000000, max_parts_in_total = 10000000,
                           max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1""")
        q(P1, f"SYSTEM STOP MERGES big.t{t}")   # does not survive a restart; the two merge limits above do

    def ins(tp):
        t, p = tp
        seed = t * 1000000 + p
        for attempt in range(5):
            try:
                q(P1, f"INSERT INTO big.t{t} SELECT number + {p} * 1000, {sel.format(seed=seed)} FROM numbers(64)", 600)
                return
            except Exception as e:  # noqa
                log(f"insert t{t} p{p} attempt {attempt}: {e.read().decode()[:200] if hasattr(e, 'read') else e}")
                time.sleep(2)
        raise RuntimeError("insert failed")

    with cf.ThreadPoolExecutor(a.threads) as ex:
        list(ex.map(mk, range(a.tables)))
        list(ex.map(ins, [(t, p) for t in range(a.tables) for p in range(a.parts)]))
    q(P1, "SYSTEM FLUSH LOGS blob_storage_log")
    blobs = q(P1, "SELECT count() FROM system.blob_storage_log WHERE event_type = 'Upload' AND remote_path LIKE '%/blobs/%' AND error = ''")
    log(f"build: {a.tables} tables x {a.parts} parts, {blobs} blob uploads, {time.time() - t0:.0f} s, rss {rss_gb()}")

if a.delay_ms:
    netem("add", a.delay_ms)

if "first" in steps:
    rounds_until_quiet("first")
if "idle" in steps:
    for n in range(1, a.idle_rounds + 1):
        gc_round("idle", n)
if "bgidle" in steps:
    # The background scheduler on an idle pool: every request of both servers in the window, by thread and object.
    t0 = time.time()
    for p in (P1, P2):
        tryq(p, "SYSTEM CAS GC START ca")
    time.sleep(a.bgidle_seconds)
    for p in (P1, P2):
        tryq(p, "SYSTEM CAS GC STOP ca")
    span = time.time() - t0
    rows = {}
    for p in (P1, P2):
        tryq(p, "SYSTEM FLUSH LOGS blob_storage_log, cas_gc_log", 600)
        out = tryq(p, f"""SELECT replaceRegexpAll(thread_name, '[0-9]+', '') thr, event_type,
                                 replaceRegexpAll(replaceRegexpAll(remote_path, '^.*soak_pool/', ''), '[0-9a-f]{{8,}}|[0-9]{{2,}}', 'N') path, count() c
                          FROM system.blob_storage_log WHERE event_time_microseconds >= fromUnixTimestamp64Milli({int(t0 * 1000)})
                          GROUP BY ALL ORDER BY c DESC LIMIT 40 FORMAT TSV""", 600)
        for line in out.split("\n"):
            f = line.split("\t")
            if len(f) == 4:
                rows[(f[0], f[1], f[2])] = rows.get((f[0], f[1], f[2]), 0) + int(f[3])
        gcr = tryq(p, f"SELECT {OUTCOME_SQL} AS outcome, count(), round(sum(duration_microseconds) / 1e6, 1), sum(ProfileEvents['S3ListObjects']) FROM system.cas_gc_log WHERE event_type = 'RoundFinish' AND event_time_microseconds >= fromUnixTimestamp64Milli({int(t0 * 1000)}) GROUP BY outcome FORMAT TSV", 600)
        log(f"bgidle rounds on {p} (outcome, count, seconds, LIST): " + gcr.replace("\n", " | "))
    total = {}
    for (thr, et, path), c in rows.items():
        total[et] = total.get(et, 0) + c
    log(f"bgidle: {span:.0f} s, logged requests by type: {total}")
    for (thr, et, path), c in sorted(rows.items(), key=lambda kv: -kv[1])[:16]:
        log(f"   {thr:16s} {et:8s} {path:44s} {c:6d}  one per {span / c:6.1f} s")
    open(f"{D}/bigpool.jsonl", "a").write(json.dumps({"step": "bgidle", "n": 0, "span_s": round(span), "by_type": total,
                                                     "rows": [[*k, c] for k, c in sorted(rows.items(), key=lambda kv: -kv[1])[:40]]}) + "\n")
if "small" in steps:
    names = q(P1, "SELECT name FROM system.parts WHERE database = 'big' AND table = 't0' AND active ORDER BY name LIMIT 10").split("\n")
    for nm in names:
        q(P1, f"ALTER TABLE big.t0 DROP PART '{nm}'")
    wait_parts_gone()
    log(f"small: dropped {len(names)} parts")
    rounds_until_quiet("small")
if "restart" in steps:
    subprocess.run(["docker", "restart"] + SERVERS, capture_output=True)
    wait_ready()
    for p in (P1, P2):
        tryq(p, "SYSTEM CAS GC STOP ca")
    log("restart: servers restarted")
    # A manual round does not take the lease of the stopped process over; the background scheduler does. Start it, time
    # the takeover, stop it again.
    t_lead = time.time()
    for p in (P1, P2):
        tryq(p, "SYSTEM CAS GC START ca")
    leader = None
    while leader is None and time.time() - t_lead < 900:
        for p in (P1, P2):
            if tryq(p, "SELECT max(is_leader) FROM system.cas_gc", 20) == "1":
                leader = p
        if leader is None:
            time.sleep(2)
    for p in (P1, P2):
        tryq(p, "SYSTEM CAS GC STOP ca")
    log(f"restart: a GC leader ({leader}) {time.time() - t_lead:.0f} s after the scheduler was started")
    open(f"{D}/bigpool.jsonl", "a").write(json.dumps({"step": "restart", "n": 0, "takeover_s": round(time.time() - t_lead, 1)}) + "\n")
    bg = tryq(leader or P1, "SELECT count(), sum(duration_microseconds) / 1e6 FROM system.cas_gc_log WHERE event_type = 'RoundFinish' AND trigger != 'Manual' AND status != 'NotLeader' AND event_time > now() - 900")
    log(f"restart: background rounds while the scheduler ran (count, seconds): {bg}")
    gc_round("restart", 1)
    gc_round("restart", 2)
if "droptab" in steps:
    t0 = time.time()
    victims = list(range(1, a.tables, 3))
    with cf.ThreadPoolExecutor(8) as ex:
        list(ex.map(lambda t: q(P1, f"DROP TABLE IF EXISTS big.t{t} SYNC"), victims))
    log(f"droptab: dropped {len(victims)} tables in {time.time() - t0:.0f} s")
    log("droptab: active parts left " + q(P1, "SELECT count() FROM system.parts WHERE database = 'big' AND active"))
    rounds_until_quiet("droptab")
if "backlog" in steps:
    t0 = time.time()
    left = q(P1, "SELECT name FROM system.tables WHERE database = 'big'").split("\n")
    with cf.ThreadPoolExecutor(8) as ex:
        list(ex.map(lambda t: q(P1, f"TRUNCATE TABLE big.{t}"), left))
    wait_parts_gone()
    log(f"backlog: truncated {len(left)} tables in {time.time() - t0:.0f} s")
    rounds_until_quiet("backlog")
if a.delay_ms:
    netem("del")
log("DONE")
