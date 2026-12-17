#!/usr/bin/env python3
"""Drain bench: build a fixed garbage backlog with GC stopped, then time GC until it is gone.

Usage: drainbench.py NAME PORT_BASE TARGET_BLOBS [--shared N] [--timeout SECONDS]
The stand must be up (tools/standup.sh). Writes runs/NAME/drain.json and prints one summary line.

Load: one MergeTree table on server 1, wide parts of 12 String columns with random bytes, so every blob is unique
(--shared N repeats one of N contents per part instead, to make blobs shared between parts).
Garbage: TRUNCATE TABLE with old_parts_lifetime = 1, merges stopped. GC is stopped on both servers during the load.
"""
import argparse, json, os, sys, time, urllib.request, concurrent.futures as cf

ap = argparse.ArgumentParser()
ap.add_argument("name"); ap.add_argument("base", type=int); ap.add_argument("blobs", type=int)
ap.add_argument("--shared", type=int, default=0)
ap.add_argument("--timeout", type=int, default=1500)
ap.add_argument("--threads", type=int, default=12)
ap.add_argument("--mixed", action="store_true",
                help="two waves and shared content: partition 1 is dropped and condemned first; then partitions 2 (unique) and 3 "
                     "(same content as partition 4, which stays) are dropped, so the next round has pending rows, taken "
                     "candidates and candidates that keep an edge. Rounds are manual (SYSTEM CAS GC RUN), GC stays stopped.")
a = ap.parse_args()
W = os.environ["GCB_WORK"]
D = f"{W}/runs/{a.name}"
P1, P2 = a.base + 11, a.base + 21


def q(port, sql, timeout=300):
    req = urllib.request.Request(f"http://127.0.0.1:{port}/?wait_end_of_query=1", data=sql.encode())
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode().strip()


def tryq(port, sql, timeout=60):
    try:
        return q(port, sql, timeout)
    except Exception as e:  # noqa
        return "ERR " + (e.read().decode()[:200] if hasattr(e, "read") else str(e))


def log(msg):
    line = time.strftime("%H:%M:%S ") + msg
    print(line, flush=True)
    open(f"{D}/drain.log", "a").write(line + "\n")


for p in (P1, P2):
    for _ in range(120):
        if tryq(p, "SELECT 1", 5) == "1":
            break
        time.sleep(2)
    else:
        sys.exit(f"server on {p} not ready")
for p in (P1, P2):
    log(f"GC STOP on {p}: " + tryq(p, "SYSTEM CAS GC STOP ca"))

q(P1, "DROP TABLE IF EXISTS default.drain SYNC")
cols = ", ".join(f"c{i} String CODEC(NONE)" for i in range(12))
q(P1, f"""CREATE TABLE default.drain (p UInt8, k UInt64, {cols}) ENGINE = MergeTree PARTITION BY p ORDER BY k
          SETTINGS storage_policy = 'ca', old_parts_lifetime = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
                   parts_to_throw_insert = 10000000, parts_to_delay_insert = 10000000, max_parts_in_total = 10000000""")
q(P1, "SYSTEM STOP MERGES default.drain")


def blobs_uploaded():
    q(P1, "SYSTEM FLUSH LOGS blob_storage_log")
    return int(q(P1, "SELECT count() FROM system.blob_storage_log WHERE event_type = 'Upload' AND remote_path LIKE '%/blobs/%' AND error = ''"))


def insert(i, part=1, content=None):
    if content is not None:
        sel = ", ".join(f"repeat(hex(sipHash128('{content}_' || toString(number), {c})), 16)" for c in range(12))
        return insert_sql(i, f"SELECT {part}, number + {i} * 1000, {sel} FROM numbers(64)")
    seed = f"toString(number % {a.shared})" if a.shared else f"toString({i}) || '_' || toString(number)"
    # 64 rows x 12 columns x 512 bytes: about 33 KiB per column file
    sel = ", ".join(f"repeat(hex(sipHash128({seed}, {c})), 16)" for c in range(12))
    if a.shared:
        sel_k = f"number + {i} * 1000"
        src = f"SELECT {part}, {sel_k}, {sel} FROM numbers(64) WHERE intDiv(number, 1) >= 0"
        # one of N contents: shift the seed by the part number modulo N
        src = src.replace(f"toString(number % {a.shared})", f"toString(({i} % {a.shared}) * 1000 + number)")
    else:
        src = f"SELECT {part}, number + {i} * 1000, {sel} FROM numbers(64)"
    insert_sql(i, src)


def insert_sql(i, src):
    for attempt in range(5):
        try:
            q(P1, f"INSERT INTO default.drain {src}", 600)
            return
        except Exception as e:  # noqa
            err = e.read().decode()[:300] if hasattr(e, "read") else str(e)
            log(f"insert {i} attempt {attempt} failed: {err}")
            time.sleep(2)
    raise RuntimeError(f"insert {i} failed 5 times")


t_load = time.time()
base_blobs = blobs_uploaded()
for i in range(4):
    insert(i, 9 if a.mixed else 1)
per_part = (blobs_uploaded() - base_blobs) / 4
if per_part < 1:
    sys.exit(f"no blob uploads per part ({per_part}); every file is inline?")
parts = int(a.blobs / per_part) if not a.shared else int(a.blobs / 12)
log(f"blobs per part {per_part:.1f}, inserting {parts} parts in {a.threads} threads")
if a.mixed:
    n = max(4, parts // 3)   # parts per wave; partition 3 and 4 share their content


    def insert_mixed(j):
        insert(100000 + j, 1)
        insert(200000 + j, 2)
        insert(300000 + j, 3, content=f"s{j}")
        insert(400000 + j, 4, content=f"s{j}")
    with cf.ThreadPoolExecutor(a.threads) as ex:
        list(ex.map(insert_mixed, range(n)))
    q(P1, "ALTER TABLE default.drain DROP PARTITION 9")   # the four probe parts; their 55 blobs join wave 1
else:
    with cf.ThreadPoolExecutor(a.threads) as ex:
        list(ex.map(insert, range(4, parts)))
uploaded = blobs_uploaded() - base_blobs
load_s = time.time() - t_load
n_parts = int(q(P1, "SELECT count() FROM system.parts WHERE table = 'drain' AND active"))
log(f"load done: {n_parts} parts, {uploaded} blob uploads, {load_s:.0f} s")

def wait_outdated_gone():
    for _ in range(900):
        left = int(q(P1, "SELECT count() FROM system.parts WHERE table = 'drain' AND NOT active"))
        if left == 0:
            return
        time.sleep(2)


def manual_round():
    """One manual round on each server; the one that holds the GC lease does the work."""
    for p in (P1, P2):
        r = tryq(p, "SYSTEM CAS GC RUN ca", 3600)
        if r.startswith("ERR"):
            log(f"GC RUN on {p}: {r}")


def manual_totals(t0ms):
    tot = [0, 0, 0, 0.0]
    for p in (P1, P2):
        tryq(p, "SYSTEM FLUSH LOGS cas_gc_log")
        row = tryq(p, f"""SELECT countIf(status = 'Ok'), sum(blobs_newly_condemned), sum(blob_deletes_answered), sum(duration_microseconds) / 1e6
                          FROM system.cas_gc_log WHERE event_type = 'RoundFinish' AND trigger = 'Manual'
                            AND event_time_microseconds >= fromUnixTimestamp64Milli({t0ms})""").split("\t")
        if len(row) == 4:
            for i in range(4):
                tot[i] += float(row[i])
    return tot


if a.mixed:
    t0ms = int(time.time() * 1000)
    t_tr = time.time()
    q(P1, "ALTER TABLE default.drain DROP PARTITION 1", 7200)
    wait_outdated_gone()
    log(f"wave 1 dropped in {time.time() - t_tr:.0f} s")
    manual_round()
    w1 = manual_totals(t0ms)
    log(f"after round A: condemned {w1[1]:.0f}, deleted {w1[2]:.0f}, round seconds {w1[3]:.1f}")
    t_tr = time.time()
    q(P1, "ALTER TABLE default.drain DROP PARTITION 2", 7200)
    q(P1, "ALTER TABLE default.drain DROP PARTITION 3", 7200)
    wait_outdated_gone()
    log(f"wave 2 dropped in {time.time() - t_tr:.0f} s")
    prev = None
    for rnd in range(12):
        manual_round()
        tot = manual_totals(t0ms)
        log(f"after round {rnd + 2}: condemned {tot[1]:.0f}, deleted {tot[2]:.0f}, round seconds {tot[3]:.1f}")
        if tot[1] > w1[1] and tot[2] >= tot[1]:
            break
        if prev and prev[1] == tot[1] and prev[2] == tot[2]:
            break
        prev = tot
    res = {"name": a.name, "mode": "mixed", "parts": n_parts, "blob_uploads": uploaded, "per_part": per_part, "load_s": round(load_s, 1),
           "rounds_success": tot[0], "condemned": tot[1], "bodies_deleted": tot[2], "round_seconds": round(tot[3], 1),
           "round_a_seconds": round(w1[3], 1), "drain_s": round(tot[3], 1), "timed_out": tot[2] < tot[1],
           "blobs_per_s": round(tot[2] / tot[3], 1) if tot[3] else None}
    json.dump(res, open(f"{D}/drain.json", "w"), indent=1)
    log("RESULT " + json.dumps(res))
    sys.exit(0)

t_tr = time.time()
q(P1, "TRUNCATE TABLE default.drain", 7200)
log(f"TRUNCATE took {time.time() - t_tr:.0f} s")
for _ in range(900):
    left = int(q(P1, "SELECT count() FROM system.parts WHERE table = 'drain'"))
    if left == 0:
        break
    time.sleep(2)
log(f"truncated, parts left {left}")

gcsum = """SELECT countIf(status = 'Ok'), sum(blobs_newly_condemned), sum(blob_deletes_answered), sum(duration_microseconds) / 1e6,
                  toUnixTimestamp64Milli(maxIf(event_time_microseconds, blob_deletes_answered > 0)) / 1000,
                  toUnixTimestamp64Milli(maxIf(event_time_microseconds, blobs_newly_condemned > 0)) / 1000
           FROM system.cas_gc_log WHERE event_type = 'RoundFinish' AND event_time_microseconds >= fromUnixTimestamp64Milli({t0})"""
t0 = time.time()
t0ms = int(t0 * 1000)
for p in (P1, P2):
    log(f"GC START on {p}: " + tryq(p, "SYSTEM CAS GC START ca"))
done_at = None
state = (0, 0, 0, 0.0, 0.0, 0.0)
target = None
while time.time() - t0 < a.timeout:
    time.sleep(5)
    tot = [0, 0, 0, 0.0, 0.0, 0.0]
    for p in (P1, P2):
        r = tryq(p, "SYSTEM FLUSH LOGS cas_gc_log")
        row = tryq(p, gcsum.format(t0=t0ms)).split("\t")
        if len(row) == 6:
            for i in range(4):
                tot[i] += float(row[i])
            tot[4] = max(tot[4], float(row[4])); tot[5] = max(tot[5], float(row[5]))
    state = tot
    condemned, deleted = tot[1], tot[2]
    # every unique blob is condemned once and deleted once; shared content has fewer distinct blobs than uploads
    if condemned > 0 and deleted >= condemned and time.time() - tot[5] > 25:
        done_at = tot[4]
        break
drain_s = (done_at - t0) if done_at else None
res = {"name": a.name, "parts": n_parts, "blob_uploads": uploaded, "per_part": per_part, "load_s": round(load_s, 1), "shared": a.shared,
       "rounds_success": state[0], "condemned": state[1], "bodies_deleted": state[2], "round_seconds": round(state[3], 1),
       "drain_s": round(drain_s, 1) if drain_s else None, "timed_out": done_at is None,
       "blobs_per_s": round(state[2] / drain_s, 1) if drain_s else None}
json.dump(res, open(f"{D}/drain.json", "w"), indent=1)
log("RESULT " + json.dumps(res))
