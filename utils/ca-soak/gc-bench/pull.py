#!/usr/bin/env python3
"""Pull one stand's GC and request profile into xstore/<name>.json.

Usage: pull.py NAME HTTP_PORT_1 HTTP_PORT_2
Sums both servers. Sources: system.cas_gc_log (rounds, phases, round-thread ProfileEvents),
system.blob_storage_log (PUT / DELETE / GET with thread names), system.query_log, system.part_log.
"""
import json, sys, urllib.request, collections, os

name, ports = sys.argv[1], sys.argv[2:]
HERE = os.path.join(os.environ["GCB_WORK"], "profiles")

CAT = """multiIf(
    remote_path LIKE '%/blob-intents/%', 'blob_intent',
    remote_path LIKE '%/blobs/%', 'blob',
    remote_path LIKE '%/staging/%', 'staging',
    remote_path LIKE '%/cas/manifests/%', 'manifest',
    remote_path LIKE '%/cas/ns/stream/%/_log/%', 'ref_log',
    remote_path LIKE '%/cas/ns/stream/%', 'ref_stream',
    remote_path LIKE '%/cas/ns/state/%', 'ns_state',
    remote_path LIKE '%/cas/ref_catalog%', 'ref_catalog',
    remote_path LIKE '%/gc/server-roots/%', 'gc_server_roots',
    remote_path LIKE '%/gc/gen/%', 'gc_gen',
    remote_path LIKE '%/gc/%', 'gc_other',
    remote_path LIKE '%/mounts/%' OR remote_path LIKE '%mount%', 'mount', 'other')"""
ERR = """multiIf(error = '', '', error ILIKE '%timeout%', 'timeout', error ILIKE '%404%' OR error ILIKE '%NoSuchKey%' OR error ILIKE '%not found%' OR error ILIKE '%does not exist%', '404', error ILIKE '%precondition%' OR error ILIKE '%412%', '412', substring(error, 1, 40))"""
THR = "replaceRegexpAll(thread_name, '[0-9]+', '')"
# The old round outcome names, derived from `status` and `error_code` of a `RoundFinish` row; a `Failed` round
# with a transient code is `Aborted`; `render.py` and
# the other tools of this directory group by them.
OUTCOME = ("multiIf(status = 'Ok', 'Success', status = 'NotLeader', 'NotALeader', status = 'TooFewChanges', 'Deferred', "
           "status = 'Cancelled', 'Stopped', status = 'Failed' AND errorCodeToName(error_code) IN "
           "('S3_ERROR', 'NETWORK_ERROR', 'ABORTED', 'TIMEOUT_EXCEEDED', 'SOCKET_TIMEOUT', 'MEMORY_LIMIT_EXCEEDED'), 'Aborted', "
           "'Error')")


def q(port, sql):
    req = urllib.request.Request(f"http://127.0.0.1:{port}/?max_execution_time=900&allow_experimental_analyzer=1", data=(sql + " FORMAT JSON").encode())
    try:
        with urllib.request.urlopen(req, timeout=900) as r:
            return json.loads(r.read())["data"]
    except Exception as e:  # noqa
        body = e.read().decode()[:300] if hasattr(e, "read") else str(e)
        print(f"  !! {name}:{port}: {body}", file=sys.stderr)
        return []


Q = {}
WORK = "blobs_newly_condemned > 0 OR blob_deletes_answered > 0 OR manifests_deleted > 0"
Q["rounds"] = f"""SELECT {OUTCOME} outcome, count() n, sum(duration_microseconds)/1e6 s, sum(blobs_newly_condemned) condemned, sum(blob_deletes_answered) bodies,
    sum(manifests_deleted) manifests, sum(blobs_scheduled_for_deletion) confirmed, sum(blob_delete_failures) body_failed,
    countIf({WORK}) n_work,
    sumIf(duration_microseconds, {WORK})/1e6 s_work,
    max(duration_microseconds)/1e6 max_s, toString(min(event_time)) t0, toString(max(event_time)) t1
    FROM system.cas_gc_log WHERE event_type='RoundFinish' GROUP BY outcome"""
Q["round_pe"] = f"""SELECT {OUTCOME} outcome, sumMap(ProfileEvents) pe FROM system.cas_gc_log WHERE event_type='RoundFinish' GROUP BY outcome"""
Q["phases"] = f"""WITH r AS (SELECT gc_round_attempt_id, anyIf({OUTCOME}, event_type='RoundFinish') o FROM system.cas_gc_log GROUP BY gc_round_attempt_id)
    SELECT o outcome, phase, count() n, sum(duration_microseconds)/1e6 s, max(duration_microseconds)/1e6 max_s, sumMap(ProfileEvents) pe
    FROM system.cas_gc_log g INNER JOIN r USING gc_round_attempt_id WHERE event_type='PhaseFinish' GROUP BY o, phase"""
Q["phase_x_blob"] = f"""WITH r AS (SELECT gc_round_attempt_id, anyIf({OUTCOME}, event_type='RoundFinish') o FROM system.cas_gc_log GROUP BY gc_round_attempt_id HAVING o IN ('Success','Aborted')),
    ph AS (SELECT phase, event_time_microseconds - toIntervalMicrosecond(duration_microseconds) AS ps, event_time_microseconds AS pe, 1 AS k
       FROM system.cas_gc_log g INNER JOIN r USING gc_round_attempt_id WHERE event_type='PhaseFinish' AND duration_microseconds > 200000),
    b AS (SELECT event_time_microseconds AS t, 1 AS k, {CAT} AS cat, event_type AS et, {THR} AS thr, elapsed_microseconds AS el, {ERR} AS err
       FROM system.blob_storage_log WHERE query_id = '')
    SELECT phase, thr, cat, et, err, count() n, sum(el)/1e6 el_s, quantile(0.5)(el)/1e3 p50_ms, quantile(0.99)(el)/1e3 p99_ms
    FROM b ASOF INNER JOIN ph p ON b.k = p.k AND b.t >= p.ps WHERE b.t <= p.pe GROUP BY phase, thr, cat, et, err"""
Q["phase_long"] = f"""WITH r AS (SELECT gc_round_attempt_id, anyIf({OUTCOME}, event_type='RoundFinish') o FROM system.cas_gc_log GROUP BY gc_round_attempt_id HAVING o IN ('Success','Aborted'))
    SELECT phase, count() n, sum(duration_microseconds)/1e6 s FROM system.cas_gc_log g INNER JOIN r USING gc_round_attempt_id
    WHERE event_type='PhaseFinish' AND duration_microseconds > 200000 GROUP BY phase"""
Q["blob_all"] = f"""SELECT {CAT} cat, event_type et, query_id = '' bg, {THR} thr, {ERR} err, count() n, sum(el)/1e6 el_s, quantile(0.5)(el)/1e3 p50_ms, quantile(0.99)(el)/1e3 p99_ms
    FROM (SELECT *, elapsed_microseconds el FROM system.blob_storage_log) GROUP BY cat, et, bg, thr, err"""
Q["inserts"] = """SELECT count() n, avg(query_duration_ms) avg_ms, quantile(0.5)(query_duration_ms) p50_ms, quantile(0.99)(query_duration_ms) p99_ms, sumMap(ProfileEvents) pe,
    countIf(exception_code != 0) failed, toString(min(event_time)) t0, toString(max(event_time)) t1
    FROM system.query_log WHERE type != 'QueryStart' AND query_kind = 'Insert' AND has(databases, 'system') = 0"""
Q["queries"] = """SELECT query_kind, count() n, avg(query_duration_ms) avg_ms, countIf(exception_code != 0) failed, sumMap(ProfileEvents) pe
    FROM system.query_log WHERE type != 'QueryStart' GROUP BY query_kind"""
Q["parts"] = """SELECT event_type, count() n, avg(duration_ms) avg_ms, sum(rows) rows, sumMap(ProfileEvents) pe FROM system.part_log GROUP BY event_type"""
Q["uptime"] = "SELECT uptime() up, toString(now()) now"

KEEP = ("S3", "DiskS3", "CAS", "LocalThreadPoolJobs", "ReadBufferFromS3Bytes", "WriteBufferFromS3Bytes")
DROP = ("AsyncLogging",)


def slim(pe):
    if isinstance(pe, dict):
        return {k: int(v) for k, v in pe.items() if k.startswith(KEEP) and not k.startswith("DiskS3")}
    return pe


out = {"name": name, "ports": ports, "servers": {}}
for p in ports:
    srv = {}
    for k, sql in Q.items():
        rows = q(p, sql)
        for r in rows:
            if "pe" in r:
                r["pe"] = slim(r["pe"])
        srv[k] = rows
    out["servers"][p] = srv
json.dump(out, open(os.path.join(HERE, name + ".json"), "w"), indent=1)
print(name, "ok", {p: {k: len(v) for k, v in s.items()} for p, s in out["servers"].items()})
