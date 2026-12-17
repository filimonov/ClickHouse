"""End-of-run evidence of a profile run (`soak.profile`): fault and GC summary, overlap evidence, log scan.

All of it reads the servers over HTTP (`soak.cluster.Node`) and the files of the run directory, so it works
for any store the stand runs on. Each function returns the text it writes; `scan_logs` also returns the
number of UNEXPECTED hits, which count as failures of the run.
"""

import glob
import gzip
import json
import os
import re
import time
from collections import Counter, defaultdict, deque
from datetime import datetime

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover
    ZoneInfo = None


def _rows(node, sql, out):
    try:
        r = node.query(sql + " FORMAT JSONEachRow", timeout=300,
                       settings={"output_format_json_quote_64bit_integers": "0"})
        return [json.loads(line) for line in r.splitlines() if line.strip()]
    except Exception as e:
        out.append("  query on %r failed: %s" % (node, str(e)[:200].replace("\n", " ")))
        return None


def _hms(ts):
    return time.strftime("%H:%M:%S", time.localtime(ts))


def fault_summary(run_dir, nodes, journal_path, disk="ca"):
    """Fault list with recovery, GC rounds by status per server (leadership changes, rounds suppressed with
    `is_parent_unconfirmed`, failed rounds), pending + standing rows over time, rounds around each freeze, and the
    intents curve."""
    out = []
    faults = []
    if os.path.exists(journal_path):
        faults = [json.loads(line) for line in open(journal_path) if line.strip()]
    out.append("== faults (%s)" % os.path.basename(journal_path))
    c = Counter((f["kind"], f["server"]) for f in faults)
    for (kind, srv), n in sorted(c.items()):
        out.append("  %-12s server %d: %d" % (kind, srv, n))
    out.append("  total %d (one line per affected server), not recovered %d" % (len(faults), sum(1 for f in faults if not f["recovered"])))
    for f in faults:
        out.append("  %s %s %s server %d (%s, leader before: %s) %s..%s  held %.0f s, served a read %.1f s after resume%s" % (
            "OK  " if f["recovered"] else "FAIL", f["kind"], f["target"], f["server"], f["why"], f["leader_before"],
            _hms(f["start"]), _hms(f["end"]), f["duration_s"], f["recover_s"], "" if f["recovered"] else "  NOT RECOVERED"))

    rounds = {}
    for srv, node in nodes.items():
        fin = _rows(node, "SELECT toFloat64(toUnixTimestamp64Micro(event_time_microseconds)) / 1e6 AS ts, status, "
                          "toString(trigger) AS trigger, gc_round_number, gc_round_attempt_id, error_code, substring(error, 1, 200) AS error, "
                          "blobs_deleted, blob_deletes_answered, blobs_pending_delete, mounts_fenced, "
                          "intDiv(duration_microseconds, 1000) AS duration_ms, "
                          "toUInt64(is_deletion_suppressed) AS suppressed "
                          "FROM system.cas_gc_log WHERE event_type = 'RoundFinish' ORDER BY event_time_microseconds", out)
        ph = _rows(node, "SELECT gc_round_attempt_id, phase, phase_metrics FROM system.cas_gc_log WHERE event_type = 'PhaseFinish' "
                         "AND phase = 'ReduceBlobReferences' AND status = 'Ok'", out)
        condemned = _rows(node, "SELECT intDiv(toUInt32(event_time), 300) AS bucket, max(value) AS condemned "
                                "FROM system.asynchronous_metric_log WHERE metric = 'CASPoolBlobsCondemned_%s' GROUP BY bucket" % disk, out)
        rounds[srv] = (fin, ph or [], {int(r["bucket"]): int(r["condemned"]) for r in condemned or []})

    out.append("")
    out.append("== GC rounds per server (system.cas_gc_log, RoundFinish rows; both triggers)")
    for srv in nodes:
        fin, ph, _ = rounds[srv]
        if fin is None:
            continue
        by = Counter(r["status"] for r in fin)
        led = [r for r in fin if r["status"] != "NotLeader"]
        out.append("server %d: rounds=%d led=%d by status: %s" % (srv, len(fin), len(led), dict(sorted(by.items()))))
        acq = lost = 0
        prev = None
        for r in fin:
            cur = r["status"] != "NotLeader"
            if prev is False and cur:
                acq += 1
            if prev is True and not cur:
                lost += 1
            prev = cur
        lease_aborts = [r for r in fin if r["status"] == "Failed" and re.search(r"lease|leader|moved during the round", r["error"], re.I)]
        out.append("  lease acquired after a NotLeader round (takeover or first lead after a restart): %d" % acq)
        out.append("  led round followed by a NotLeader round (leadership lost): %d; Failed rounds whose error names the lease, "
                   "a leader or a moved gc/state: %d" % (lost, len(lease_aborts)))
        pu = [m for m in ph if int(m["phase_metrics"]["is_parent_unconfirmed"]) == 1]
        out.append("  rounds suppressed with is_parent_unconfirmed=1 (ReduceBlobReferences row): %d; rounds with is_deletion_suppressed: %d" % (
            len(pu), sum(int(r["suppressed"]) for r in fin)))
        out.append("  mount fences by this server's rounds: %d" % sum(int(r["mounts_fenced"]) for r in fin))
        failed = Counter((r["status"], r["error_code"]) for r in fin if r["status"] in ("Failed", "Cancelled"))
        out.append("  rounds that ended Failed or Cancelled, by (status, error_code): %s" % (dict(sorted(failed.items())) or "none"))
        for (o, code), n in sorted(failed.items()):
            ex = next(r for r in fin if (r["status"], r["error_code"]) == (o, code))
            out.append("    %s code %s x%d, e.g. round %s: %s" % (o, code, n, ex["gc_round_number"], ex["error"].replace("\n", " ")[:160]))

    out.append("")
    out.append("== pending + standing rows over time (RoundFinish `blobs_pending_delete` of rounds with a `ReduceBlobReferences` row, "
               "`CASPoolBlobsCondemned_%s` of system.asynchronous_metric_log, per 5 minutes)" % disk)
    for srv in nodes:
        fin, ph, condemned = rounds[srv]
        if fin is None:
            continue
        ts = {r["gc_round_attempt_id"]: r["ts"] for r in fin}
        pending = {r["gc_round_attempt_id"]: int(r["blobs_pending_delete"]) for r in fin}
        b = defaultdict(list)
        for m in ph:
            if m["gc_round_attempt_id"] in ts:
                b[int(ts[m["gc_round_attempt_id"]] // 300)].append(pending[m["gc_round_attempt_id"]])
        for k in sorted(b):
            v = b[k]
            out.append("  server %d %s  rounds_with_fold=%d pending_rows avg=%.0f max=%d  condemned_rows max=%s" % (
                srv, _hms(k * 300), len(v), sum(v) / len(v), max(v), condemned.get(k)))

    out.append("")
    out.append("== around each long freeze (RoundFinish rows of both servers)")
    for f in [f for f in faults if f["kind"] == "freeze_long"]:
        s, e, fs = f["start"], f["end"], f["server"]
        other = 3 - fs
        out.append("freeze of server %d (%s) %s..%s" % (fs, f["why"], _hms(s), _hms(e)))
        fo = rounds.get(other, (None, [], {}))[0] or []
        took = [r for r in fo if s <= r["ts"] <= e + 5 and r["status"] != "NotLeader"]
        out.append("  server %d led %d round(s) while server %d was stopped; first led Finish %s s after the stop: %s" % (
            other, len(took), fs, ("%.0f" % (took[0]["ts"] - s)) if took else "-",
            ("round %s %s" % (took[0]["gc_round_number"], took[0]["status"])) if took else "NO TAKEOVER"))
        pre = [r for r in fo if s - 60 <= r["ts"] < s and r["status"] != "NotLeader"]
        out.append("  server %d led %d round(s) in the 60 s before the stop (it was %s)" % (other, len(pre), "the leader already" if pre else "a follower"))
        ff, fp, _ = rounds.get(fs, (None, [], {}))
        mt = {m["gc_round_attempt_id"]: m for m in fp}
        after = [r for r in (ff or []) if r["ts"] >= e][:8]
        out.append("  server %d: first RoundFinish rows after the resume (is_parent_unconfirmed, body deletes by this round):" % fs)
        for r in after:
            red = mt.get(r["gc_round_attempt_id"], {}).get("phase_metrics", {})
            out.append("    +%5.1f s round=%s trigger=%s status=%s error_code=%s is_parent_unconfirmed=%s blobs_deleted=%s "
                       "blob_deletes_answered=%s duration_ms=%s" % (
                           r["ts"] - e, r["gc_round_number"], r["trigger"], r["status"], r["error_code"],
                           red.get("is_parent_unconfirmed", "-"), r["blobs_deleted"], r["blob_deletes_answered"], r["duration_ms"]))
        de = _rows(nodes[fs], "SELECT countIf(t < %f) AS before_stop, countIf(t >= %f AND t < %f) AS while_stopped, countIf(t >= %f) AS after_resume "
                              "FROM (SELECT toFloat64(toUnixTimestamp64Micro(event_time_microseconds)) / 1e6 AS t FROM system.cas_log "
                              "WHERE event_type = 'BlobDelete') WHERE t BETWEEN %f AND %f" % (s, s, e, e, s - 15, e + 20), out)
        if de:
            out.append("  server %d BlobDelete events (cas_log): %s in the 15 s before the stop, %s while stopped, %s in the 20 s after the resume" % (
                fs, de[0]["before_stop"], de[0]["while_stopped"], de[0]["after_resume"]))
        bad = [r for r in after if r["status"] == "Ok" and (int(r["blobs_deleted"]) or int(r["blob_deletes_answered"]))]
        out.append("  server %d led rounds with body deletes among those: %d" % (fs, len(bad)))

    out.append("")
    out.append("== intents curve (intents_curve.jsonl, one online fsck per server per minute)")
    curve = os.path.join(run_dir, "intents_curve.jsonl")
    rows = [json.loads(line) for line in open(curve)] if os.path.exists(curve) else []
    out.append("  samples: %d; max intents_listed=%s; max dangling=%s (unmeasured samples skipped)" % (
        len(rows), max((r["intents_listed"] for r in rows if r["intents_listed"] is not None), default="-"),
        max((r["dangling"] for r in rows if r["dangling"] is not None), default="-")))
    for r in rows:
        out.append("  %s server %d intents_listed=%s pending_rows=%s condemned_rows=%s intents_minus_pending_rows=%s dangling=%s "
                   "reachable=%s unreachable=%s (gc row age %s s)" % (
                       r["t"], r["server"], r["intents_listed"], r["gc_pending_rows"], r["gc_condemned_rows"],
                       (r["intents_listed"] - r["gc_pending_rows"])
                       if r["intents_listed"] is not None and r["gc_pending_rows"] is not None else None,
                       r["dangling"], r["reachable"], r["unreachable"], r["gc_row_age_s"]))

    out.append("")
    out.append("== server logs: parent_unconfirmed")
    for srv in nodes:
        n = 0
        first = []
        for fn in sorted(glob.glob(os.path.join(run_dir, "srv%d" % srv, "clickhouse-server.log*"))):
            if fn.endswith(".gz"):
                continue
            with open(fn, errors="replace") as fh:
                for line in fh:
                    if "parent_unconfirmed" in line:
                        n += 1
                        if len(first) < 3:
                            first.append(line.strip()[:300])
        out.append("  server %d: %d line(s)" % (srv, n))
        out.extend("    " + x for x in first)
    return "\n".join(out) + "\n"


OVERLAP_EVENTS = ["CASBlobsReused", "CASBlobReuseTokenRejected", "CASGCIntentStandingAnomaly",
                  "CASGCRetiredBodyDeleteFailed", "CASGCIntentCreatesUnconfirmed"]


# Totals taken from `cas_log` Ok rows and `cas_gc_log` RoundFinish sums, not from `metric_log`.
SHORT_TOTALS = ["BlobIntentObserve", "CASBlobsReused", "spared", "blob_deletes_answered", "BlobIntentDelete", "BlobIntentAdopt"]


def overlap_summary(nodes, counts):
    """How often blobs were in a GC step while a writer needed the same content: `ProfileEvents` summed over
    `system.metric_log` (every life of the server), `cas_log` event counts, and per writer adoption the last
    lifecycle event of the blob before it (`cas_log` of both servers, within the janitor's retention)."""
    out = []
    total = Counter()
    events = []
    for srv, node in nodes.items():
        cols = ", ".join("sum(ProfileEvent_%s) AS %s" % (e, e) for e in OVERLAP_EVENTS)
        r = _rows(node, "SELECT %s FROM system.metric_log" % cols, out)
        out.append("== server %d (metric_log sums over all lives of the server)" % srv)
        if r:
            for e in OVERLAP_EVENTS:
                total[e] += int(r[0][e])
                out.append("  %-34s %s" % (e, r[0][e]))
        out.append("  -- cas_log event counts --")
        for x in _rows(node, "SELECT event_type, toString(status) AS status, reason, "
                             "count() AS n FROM system.cas_log WHERE event_type IN "
                             "('BlobWrite','BlobReuse','BlobIntentObserve','BlobCondemn','BlobDelete','BlobIntentAdopt',"
                             "'BlobIntentDelete') GROUP BY ALL ORDER BY 1, 2, 3", out) or []:
            out.append("  %s %s %s %s" % (x["event_type"], x["status"], x["reason"], x["n"]))
            if x["status"] == "Ok" and x["event_type"] in ("BlobIntentObserve", "BlobIntentDelete", "BlobIntentAdopt"):
                total[x["event_type"]] += int(x["n"])
        out.append("  -- cas_gc_log: rounds by status --")
        for x in _rows(node, "SELECT toString(trigger) AS trigger, status, "
                             "count() AS n FROM system.cas_gc_log WHERE event_type = 'RoundFinish' GROUP BY ALL ORDER BY 1, 2", out) or []:
            out.append("  %s %s %s" % (x["trigger"], x["status"], x["n"]))
        for x in _rows(node, "SELECT sum(blob_deletes_answered) AS blob_deletes_answered, sum(blobs_scheduled_for_deletion) AS scheduled_for_deletion, "
                             "sum(blobs_newly_condemned) AS condemned, sum(blobs_spared) AS spared, sum(blobs_replaced) AS replaced "
                             "FROM system.cas_gc_log "
                             "WHERE event_type = 'RoundFinish' AND status = 'Ok'", out) or []:
            out.append("  cas_gc_log RoundFinish sums (Ok rounds only): %s" % x)
            total["spared"] += int(x["spared"])
            total["blob_deletes_answered"] += int(x["blob_deletes_answered"])
        events += _rows(node, "SELECT toUnixTimestamp64Micro(event_time_microseconds) AS ts, toString(event_type) AS ev, blob_hash AS h "
                              "FROM system.cas_log WHERE event_type IN ('BlobReuse','BlobIntentObserve','BlobCondemn',"
                              "'BlobIntentAdopt','BlobDelete') AND blob_hash != ''", out) or []
    out.append("")
    out.append("== TOTAL over both servers")
    for e in OVERLAP_EVENTS + SHORT_TOTALS:
        out.append("  %-34s %s" % (e, total[e]))
    out.append("")
    out.append("== writer adoptions by the last lifecycle event of the blob before the adoption")
    life = defaultdict(list)
    for x in events:
        if x["ev"] in ("BlobCondemn", "BlobDelete", "BlobIntentObserve"):
            life[x["h"]].append((int(x["ts"]), x["ev"]))
    for v in life.values():
        v.sort()
    by = Counter()
    for x in events:
        if x["ev"] != "BlobReuse":
            continue
        prev = [ev for ts, ev in life.get(x["h"], []) if ts <= int(x["ts"])]
        by[prev[-1] if prev else "none in window"] += 1
    for k, n in by.most_common():
        out.append("  %-24s %d" % (k, n))
    out.append("  (last event before the BlobReuse: BlobCondemn = GC condemned the blob, BlobDelete = GC deleted its body,"
               " BlobIntentObserve = a writer found its deletion intent)")
    out.append("")
    out.append("== driver-side evidence (intents workload counters)")
    for k in ("inserts", "boomerang_inserts", "inserts_of_unreferenced_content", "inserts_of_unreferenced_content_gap_lt_30s",
              "inserts_of_unreferenced_content_gap_lt_10s", "drops", "truncates", "drop_partitions", "attach_from", "attach_from_refused",
              "move_partition", "move_partition_refused", "clone_as", "clone_as_refused", "copy_gave_up", "copy_uncertain", "copy_dst_reads"):
        out.append("  %-48s %s" % (k, counts.get(k)))
    short = " ".join("%s=%s" % (e, total[e]) for e in SHORT_TOTALS)
    return "\n".join(out) + "\n", short


LOG_HARD = re.compile(r"LOGICAL_ERROR|Logical error|Segmentation|\bFatal\b|Sanitizer|AddressSanitizer|SIGSEGV|SIGABRT")
LOG_SOFT = re.compile(r"CORRUPTED_DATA|dangling", re.I)
LOG_ANY = re.compile(LOG_HARD.pattern + "|" + LOG_SOFT.pattern, re.I)
FAULT_LINE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) \[\w+\] (FAULT-START|FAULT-END) server (\d)")


def fault_windows(run_log):
    """Per server: [(from, to)] epochs, from a fault's start - 1 s to its end + 30 s; a fault without an end stays open."""
    windows = {1: [], 2: []}
    started = {}
    for line in open(run_log, errors="replace"):
        m = FAULT_LINE.match(line)
        if not m:
            continue
        t = time.mktime(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S"))
        n = int(m.group(3))
        if m.group(2) == "FAULT-START":
            started[n] = t
        elif n in started:
            windows[n].append((started.pop(n) - 1, t + 30))
    for n, t in started.items():
        windows[n].append((t - 1, float("inf")))
    return windows


def scan_logs(run_dir, run_log, server_tz, allow_file):
    """Scans both servers' logs for hard-failure patterns. UNEXPECTED counts as a failure; NOISE is a soft pattern
    (`CORRUPTED_DATA`, `dangling`) inside a fault window of that server; ALLOWED matches `allow_file`.
    Returns (text, unexpected)."""
    allow = []
    if os.path.exists(allow_file):
        for line in open(allow_file):
            if line.startswith("#") or not line.strip():
                continue
            rx, _, why = line.rstrip("\n").partition("\t")
            allow.append((re.compile(rx), why))
    windows = fault_windows(run_log)
    tz = ZoneInfo(server_tz) if (ZoneInfo and server_tz) else None
    out = []
    seen = set()
    counts = {"UNEXPECTED": 0, "NOISE": 0, "ALLOWED": 0}
    total_lines = 0

    def classify(n, line):
        key = (n, line[:120])   # the same event is in clickhouse-server.log and .err.log
        if key in seen:
            return None
        seen.add(key)
        ts = None
        m = re.match(r"(\d{4})\.(\d\d)\.(\d\d) (\d\d:\d\d:\d\d)", line)
        if m:
            dt = datetime.strptime("%s-%s-%s %s" % m.groups(), "%Y-%m-%d %H:%M:%S")
            ts = dt.replace(tzinfo=tz).timestamp() if tz else dt.timestamp()
        for rx, why in allow:
            if rx.search(line):
                counts["ALLOWED"] += 1
                return "ALLOWED (%s)" % why
        if LOG_HARD.search(line) or ts is None or not any(a <= ts <= b for a, b in windows[n]):
            counts["UNEXPECTED"] += 1
            return "UNEXPECTED"
        counts["NOISE"] += 1
        return "NOISE (inside a fault window of the server)"

    for n in (1, 2):
        files = sorted(glob.glob(os.path.join(run_dir, "srv%d" % n, "clickhouse-server*.log*")), key=lambda f: ("err" in f, f))
        files += sorted(glob.glob(os.path.join(run_dir, "srv%d" % n, "docker.log")))
        for fn in files:
            opener = gzip.open if fn.endswith(".gz") else open
            before = deque(maxlen=2)     # streamed: a rotated trace log is hundreds of MB
            after = 0
            with opener(fn, "rt", errors="replace") as f:
                for i, raw in enumerate(f):
                    line = raw.rstrip("\n")
                    total_lines += 1
                    cls = classify(n, line) if LOG_ANY.search(line) else None
                    if cls is not None:
                        out.append("%s server=%d %s:%d" % (cls, n, os.path.basename(fn), i + 1))
                        out.extend("     " + b[:400] for b in before)
                        out.append("    >" + line[:400])
                        after = 2
                    elif after:
                        out.append("     " + line[:400])
                        after -= 1
                    before.append(line)
    out.append("TOTAL scanned_lines=%d unexpected=%d noise=%d allowed=%d" % (total_lines, counts["UNEXPECTED"], counts["NOISE"], counts["ALLOWED"]))
    return "\n".join(out) + "\n", counts["UNEXPECTED"]
