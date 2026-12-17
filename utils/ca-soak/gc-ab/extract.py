#!/usr/bin/env python3
"""Print per-phase GC time and counters, by round class, for one collected run.

usage: extract.py RUN_DIR

RUN_DIR is a directory made by run-stand.sh: raw/gc_log_<container>.tsv (harness dump),
predown/<node>/{events,part_log}.tsv (harness pre-teardown dump), snap/*.tsv (wrapper live queries).
A plain harness run directory also works: only raw/ is required, the rest is skipped when absent.
"""
import csv
import glob
import os
import re
import sys
from collections import defaultdict

csv.field_size_limit(10**9)

ROUND_EVENTS = [
    "DiskS3ListObjects", "DiskS3HeadObject", "DiskS3GetObject", "DiskS3DeleteObjects",
    "CASBlobsDeleted", "CASManifestsDeleted",
]
# Per-round counts the server does not export as ProfileEvents: sums of `phase_metrics` keys over the round's
# `PhaseFinish` rows. A round that did not reach a phase has none of its keys. Reads issued are the reads started
# ahead plus the reads made inline.
NOT_MEASURED = "not measured: candidate_head_reads_*, pending_head_reads_ahead, pending_head_reads_ahead_used, pending_head_reads_inline removed"
READ_FAMILIES = ["ref_log", "checkpoint", "manifest"]
ROUND_PHASE_METRICS = [f"{f}{s}" for f in READ_FAMILIES for s in ("_reads_ahead", "_reads_inline")] + [
    "ref_objects_planned", "ref_objects_deleted",
]
READ_AHEAD_SUFFIXES = ("_reads_ahead", "_reads_ahead_used", "_reads_inline")
RUN_WIDE_EVENTS = [
    "DiskS3ListObjects", "DiskS3HeadObject", "DiskS3GetObject", "DiskS3DeleteObjects",
    "CASBlobsDeleted", "CASManifestsDeleted",
]
JANITOR_METRICS = ["removed_namespace_objects_listed", "removed_namespace_objects_deleted",
                   "removed_namespace_objects_leaked"]
# The phase that publishes each `phase_metrics` key read here (phase-metrics table of `system.cas_gc_log`).
PHASE_OF_KEY = {
    **{f"{f}{s}": "ReadRefChanges" for f in ("ref_log", "checkpoint", "manifest") for s in READ_AHEAD_SUFFIXES},
    "ref_logs_applied": "ReadRefChanges",
    "ref_objects_planned": "DeleteFoldedRefObjects",
    "ref_objects_deleted": "DeleteFoldedRefObjects",
    **{k: "DeleteRemovedNamespaceObjects" for k in JANITOR_METRICS},
}
PE_RE = re.compile(r"'(\w+)':(-?\d+)")


def read_tsv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE))


def pe(s):
    return {k: int(v) for k, v in PE_RE.findall(s or "")}


def round_metrics(phases):
    """Sum every `phase_metrics` key over one round's `PhaseFinish` rows. Every key of PHASE_OF_KEY is present: 0 when
    the round has no row of its phase. Raises KeyError when an `Ok` row lacks a key of its phase, so a renamed key
    does not read as 0; a phase that threw lacks the keys it had not recorded."""
    out = dict.fromkeys(PHASE_OF_KEY, 0)
    for ph in phases:
        m = pe(ph["phase_metrics"])
        if ph["status"] == "Ok":
            missing = [k for k, p in PHASE_OF_KEY.items() if p == ph["phase"] and k not in m]
            if missing:
                raise KeyError(f"{ph['phase']} row of round {ph['gc_round_attempt_id']} lacks {missing}")
        for k, v in m.items():
            out[k] = out.get(k, 0) + v
    return out


def read_ahead_totals(m):
    """(started ahead, of them used, made inline) over the read families in a round's summed `phase_metrics`."""
    return tuple(sum(v for k, v in m.items() if k.endswith(sfx)) for sfx in READ_AHEAD_SUFFIXES)


def ts(s):
    """'YYYY-MM-DD HH:MM:SS[.ffffff]' -> float seconds (naive; only differences matter)."""
    from datetime import datetime
    fmt = "%Y-%m-%d %H:%M:%S.%f" if "." in s else "%Y-%m-%d %H:%M:%S"
    return datetime.strptime(s, fmt).timestamp()


def mutation_window(run):
    lo, hi = None, None
    for path in glob.glob(os.path.join(run, "predown", "*", "part_log.tsv")):
        for r in read_tsv(path):
            if r["event_type"] in ("MutatePartStart", "MutatePart"):
                t = ts(r["event_time_microseconds"])
                lo = t if lo is None else min(lo, t)
                hi = t if hi is None else max(hi, t)
    return lo, hi


def load_rounds(run):
    rounds = []
    for path in sorted(glob.glob(os.path.join(run, "raw", "gc_log_*.tsv"))):
        node = os.path.basename(path)[len("gc_log_"):-len(".tsv")]
        by_id = defaultdict(lambda: {"phases": []})
        for r in read_tsv(path):
            d = by_id[r["gc_round_attempt_id"] or r["gc_id"]]
            if r["event_type"] == "RoundStart":
                d["start"] = ts(r["event_time_microseconds"])
            elif r["event_type"] == "PhaseFinish":
                d["phases"].append(r)
            elif r["event_type"] == "RoundFinish":
                d["finish"] = r
                d["end"] = ts(r["event_time_microseconds"])
        for d in by_id.values():
            if "finish" in d:
                d["node"] = node
                rounds.append(d)
    rounds.sort(key=lambda d: (d["node"], d["end"]))
    return rounds


def load_metric_log(run, node):
    """Per-second process-wide DiskS3 counters: [(t, head, list, get, delete)]; [] when not collected."""
    path = os.path.join(run, "snap", f"metric_log_{node}.tsv")
    out = []
    if os.path.exists(path):
        for line in open(path):
            f = line.rstrip("\n").split("\t")
            if len(f) == 5:
                out.append((ts(f[0]), *[int(x) for x in f[1:]]))
    return out


def classify(d, lo, hi):
    if lo is None:
        return "all"
    start = d.get("start", d["end"])
    if d["end"] < lo:
        return "before"
    if start > hi:
        return "after"
    return "during"


def main():
    if len(sys.argv) != 2:
        print(__doc__)
        return 2
    run = sys.argv[1]
    lo, hi = mutation_window(run)
    for name in ("binary.txt", "run_meta.txt"):
        p = os.path.join(run, name)
        if os.path.exists(p):
            print(open(p).read().rstrip())
    if lo is None:
        print("mutation window: unknown (no predown/*/part_log.tsv); all rounds labelled 'all'")
    else:
        print(f"mutation window (part_log MutatePart*): {hi - lo:.1f} s")
    rounds = load_rounds(run)
    print(f"gc rounds: {len(rounds)}")
    print(f"{NOT_MEASURED}\n")

    hdr = ["node", "rnd", "trigger", "class", "dur_ms", "objs_del", "mf_del", "ref_log_reads",
           "mf_reads", "ra_ahead", "ra_used", "ra_inline", "delobj", "jan_del"]
    print("== per round (round-total ProfileEvents from the RoundFinish row; reads from PhaseFinish phase_metrics)")
    print("\t".join(hdr))
    tot = defaultdict(lambda: defaultdict(int))     # class -> event -> sum
    phase_ms = defaultdict(lambda: defaultdict(float))   # class -> phase -> ms
    phase_max = defaultdict(lambda: defaultdict(float))
    jan = defaultdict(lambda: defaultdict(int))
    pm_tot = defaultdict(lambda: defaultdict(int))   # class -> phase_metrics key -> sum
    for d in rounds:
        f = d["finish"]
        cls = classify(d, lo, hi)
        p = pe(f["ProfileEvents"])
        rm = round_metrics(d["phases"])
        jd = rm["removed_namespace_objects_deleted"]
        ra = read_ahead_totals(rm)
        for k in ROUND_PHASE_METRICS:
            pm_tot[cls][k] += rm[k]
            pm_tot["ALL"][k] += rm[k]
        for key, v in zip(("ra_ahead", "ra_used", "ra_inline"), ra):
            pm_tot[cls][key] += v
            pm_tot["ALL"][key] += v
        for ph in d["phases"]:
            ms = int(ph["duration_microseconds"] or 0) / 1000.0
            phase_ms[cls][ph["phase"]] += ms
            phase_max[cls][ph["phase"]] = max(phase_max[cls][ph["phase"]], ms)
            phase_ms["ALL"][ph["phase"]] += ms
            phase_max["ALL"][ph["phase"]] = max(phase_max["ALL"][ph["phase"]], ms)
        for k in JANITOR_METRICS:
            jan[cls][k] += rm[k]
            jan["ALL"][k] += rm[k]
        for ev in ROUND_EVENTS:
            tot[cls][ev] += p.get(ev, 0)
            tot["ALL"][ev] += p.get(ev, 0)
        tot[cls]["dur_ms"] += int(f["duration_microseconds"] or 0) // 1000
        tot["ALL"]["dur_ms"] += int(f["duration_microseconds"] or 0) // 1000
        tot[cls]["rounds"] += 1
        tot["ALL"]["rounds"] += 1
        print("\t".join(str(x) for x in [
            d["node"].replace("ca-soak-", ""), f["gc_round_number"], f["trigger"], cls, int(f["duration_microseconds"] or 0) // 1000,
            f["blobs_deleted"], f["manifests_deleted"],
            rm["ref_log_reads_ahead"] + rm["ref_log_reads_inline"],
            rm["manifest_reads_ahead"] + rm["manifest_reads_inline"],
            *ra, p.get("DiskS3DeleteObjects", 0), jd]))

    win = defaultdict(lambda: [0, 0, 0, 0])   # class -> head, list, get, delete over the round windows
    ml = {}
    seen = set()    # a 1 s bucket is counted once per node even when two rounds touch it
    for d in rounds:
        if d["node"] not in ml:
            ml[d["node"]] = load_metric_log(run, d["node"])
        if int(d["finish"]["duration_microseconds"] or 0) < 20000:
            continue    # a follower's no-op round
        a, b = d.get("start", d["end"]), d["end"]
        for row in ml[d["node"]]:
            if a - 1 <= row[0] <= b and (d["node"], row[0]) not in seen:
                seen.add((d["node"], row[0]))
                for i in range(4):
                    win[classify(d, lo, hi)][i] += row[i + 1]
                    win["ALL"][i] += row[i + 1]

    classes = [c for c in ("before", "during", "after", "all", "ALL") if c in tot]
    print("\n== per-phase duration, ms: sum (max single) by round class; ALL = every round")
    phases = sorted({p for c in classes for p in phase_ms[c]})
    print("\t".join(["phase"] + classes))
    for ph in phases:
        print("\t".join([ph] + [f"{phase_ms[c][ph]:.0f} ({phase_max[c][ph]:.0f})" for c in classes]))
    print("\t".join(["round dur_ms (RoundFinish)"] + [str(int(tot[c]["dur_ms"])) for c in classes]))

    print("\n== ProfileEvents summed over rounds, by round class (RoundFinish rows; nonzero-only, so absent = 0)")
    print("\t".join(["event"] + classes))
    for ev in ["rounds"] + ROUND_EVENTS:
        print("\t".join([ev] + [str(tot[c][ev]) for c in classes]))
    print("\n== phase_metrics summed over rounds, by round class (PhaseFinish rows)")
    print("\t".join(["metric"] + classes))
    for k in ROUND_PHASE_METRICS + ["ra_ahead", "ra_used", "ra_inline"]:
        print("\t".join([k] + [str(pm_tot[c][k]) for c in classes]))
    if ml and any(ml.values()):
        print("\n== process-wide DiskS3 calls during GC round windows (metric_log, 1 s buckets, +-1 s; includes any insert/merge traffic in the window)")
        print("\t".join(["event"] + classes))
        for i, name in enumerate(["DiskS3HeadObject", "DiskS3ListObjects", "DiskS3GetObject", "DiskS3DeleteObjects"]):
            print("\t".join([name] + [str(win[c][i]) for c in classes]))
    print("\n== janitor metrics (`DeleteRemovedNamespaceObjects` phase), summed")
    print("\t".join(["metric"] + classes))
    for k in JANITOR_METRICS:
        print("\t".join([k] + [str(jan[c][k]) for c in classes]))

    print("\n== run-wide system.events at end of run (whole process lifetime, not only GC)")
    for path in sorted(glob.glob(os.path.join(run, "predown", "*", "events.tsv"))):
        node = path.split(os.sep)[-2]
        ev = {}
        with open(path) as fh:
            next(fh)
            for line in fh:
                parts = line.rstrip("\n").split("\t")
                if len(parts) >= 2:
                    ev[parts[0]] = parts[1]
        print(node + ": " + ", ".join(f"{k}={ev.get(k, 'n/a')}" for k in RUN_WIDE_EVENTS))

    lu = os.path.join(run, "snap", "list_under.tsv")
    if os.path.exists(lu):
        print("\n== LIST requests by prefix (text_log 'listUnder' trace lines; node, prefix, lines, s3_list_requests)")
        print(open(lu).read().rstrip())
    print("\nnot exposed by any artefact: distinct ManifestIds per round, decoded bodies and edges per round, "
          "and the `gc/` LIST count per round (`cas_requests_total` has it only server-wide).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
