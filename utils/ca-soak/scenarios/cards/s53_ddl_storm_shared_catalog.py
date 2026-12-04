"""S53: concurrent DDL from three servers of one pool against a grown ref catalog.

The ref catalog is one object of the pool that every `CREATE` and `DROP` of every server rewrites with a
conditional write. A server whose write loses the race reads the catalog again and retries; with enough
writers and a catalog large enough that one write takes tens of milliseconds, a retry can lose every time
and the statement ends with `NETWORK_ERROR` ("did not converge"). This card grows the catalog first, then
runs a mixed DDL storm from client threads on all three servers at once: distributed `CREATE`/`DROP` on
fresh names (the DDL worker of each server writes the catalog) and plain ones (the dropped-table worker and
the statement itself write it), each with a tiny `INSERT` in between.

Hard verdicts: no statement ends with "did not converge"; no statement ends with code 210 unless its
message names a fence or a lease; no other statement failure; every distributed statement ends inside its
distributed DDL timeout; no server log line says "did not converge"; the servers agree on the set of tables
at the end; the common end checkpoint (fsck, GC fixpoint) is clean.

Measured and reported, no threshold: catalog size at the start, maximum and end; p50/p99/max statement time
per statement kind; lost conditional writes: the `cas_requests_total` cell `other`/`compare_and_swap`/`conflict` counts writes the
store refused for a key that is neither a blob, a manifest nor a ref, so it bounds the lost catalog races from
above; the server totals give the mean per DDL statement. `query_log` has no per-statement counts of it.

Needs three servers on one pool and a cluster named `scn` over them: the `scn3` stand of
`stands/upload_stop/scn.py`. With fewer servers the card ends inconclusive.
"""

import re
import threading
import time

from soak.cluster import QueryError

from ..framework import observe
from ..framework.base import Scenario, register
from ..framework.report import Verdict
from . import _common

_PREFIX = "s53"
_CLUSTER = "scn"
_RUSTFS_CATALOG_DIR = "/data/test/soak_pool/cas/ref_catalog"
# Cells of `cas_requests_total` (see `observe.request_count`) summed per server.
_COUNTS = {
    "other_cas_conflict": ("other", "compare_and_swap", "conflict"),
    "ref_cas_conflict": ("ref", "compare_and_swap", "conflict"),
    "conditional_write_calls": (None, "compare_and_swap", None),
    "conditional_write_errors": (None, "compare_and_swap", "error"),
}
_LEASE_WORDS = ("fence", "lease")
_TABLE_DDL = "(id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS storage_policy = 'ca'"


def _catalog_bytes():
    """Size of the newest version of the catalog object as RustFS stores it: its newest `part.*` file, or
    `xl.meta` when the object is small enough to be inlined. RustFS keeps the data directory of a replaced
    version for a while, so summing the directory would count a rewrite twice. None when the probe fails."""
    rc, out, _ = _docker_exec(
        observe.rustfs_container(),
        ["sh", "-c", f"find {_RUSTFS_CATALOG_DIR} -type f | xargs -r stat -c '%Y %s %n'"])
    if rc != 0 or not out.strip():
        return None
    rows = [line.split(" ", 2) for line in out.splitlines() if line.strip()]
    parts = [(int(t), int(sz)) for t, sz, name in rows if "/part." in name]
    if parts:
        return max(parts)[1]
    return max((int(t), int(sz)) for t, sz, name in rows)[1]


def _docker_exec(container, argv, timeout_s=30.0):
    import subprocess
    try:
        p = subprocess.run(["docker", "exec", container, *argv], capture_output=True, text=True,
                           timeout=timeout_s)
        return p.returncode, p.stdout, p.stderr
    except Exception as e:
        return 1, "", str(e)


def _percentile(sorted_values, q):
    if not sorted_values:
        return None
    i = min(len(sorted_values) - 1, int(round(q * (len(sorted_values) - 1))))
    return sorted_values[i]


def _code_of(body):
    m = re.search(r"Code: (\d+)", body or "")
    return int(m.group(1)) if m else None


class _Recorder:
    def __init__(self):
        self.lock = threading.Lock()
        self.durations = {}      # kind -> [seconds]
        self.failures = []       # dicts
        self.statements = 0

    def run(self, node, kind, sql, *, timeout, settings=None):
        t0 = time.monotonic()
        failure = None
        try:
            node.command(sql, timeout=timeout, settings=settings)
        except QueryError as e:
            failure = {"code": _code_of(e.body), "http": e.code, "message": (e.body or "").strip()[:600]}
        except Exception as e:
            failure = {"code": None, "http": None, "message": f"{type(e).__name__}: {e}"[:600]}
        dt = time.monotonic() - t0
        with self.lock:
            self.statements += 1
            self.durations.setdefault(kind, []).append(dt)
            if failure is not None:
                failure.update(kind=kind, server=node.container, seconds=round(dt, 2), sql=sql[:300])
                self.failures.append(failure)
        return failure is None


def _worker(node, server_idx, thread_idx, deadline, rec, ddl_timeout_s):
    settings = {"distributed_ddl_task_timeout": ddl_timeout_s}
    sock_timeout = ddl_timeout_s + 90
    i = 0
    while time.monotonic() < deadline:
        i += 1
        if i % 2:
            name = f"{_PREFIX}_c_{server_idx}_{thread_idx}_{i}"
            ok = rec.run(node, "create_on_cluster",
                         f"CREATE TABLE IF NOT EXISTS {name} ON CLUSTER {_CLUSTER} {_TABLE_DDL}",
                         timeout=sock_timeout, settings=settings)
            if ok:
                rec.run(node, "insert", f"INSERT INTO {name} SELECT number FROM numbers(10)", timeout=120)
            rec.run(node, "drop_on_cluster", f"DROP TABLE IF EXISTS {name} ON CLUSTER {_CLUSTER} SYNC",
                    timeout=sock_timeout, settings=settings)
        else:
            name = f"{_PREFIX}_p_{server_idx}_{thread_idx}_{i}"
            ok = rec.run(node, "create_plain", f"CREATE TABLE IF NOT EXISTS {name} {_TABLE_DDL}", timeout=300)
            if ok:
                rec.run(node, "insert", f"INSERT INTO {name} SELECT number FROM numbers(10)", timeout=120)
            rec.run(node, "drop_plain", f"DROP TABLE IF EXISTS {name} SYNC", timeout=300)


def _events_total(nodes):
    out = {}
    for n in nodes:
        snapshot = observe.events_snapshot(n)
        out[n.container] = {name: observe.request_count(snapshot, *cell) for name, cell in _COUNTS.items()}
        out[n.container]["conditional_write_calls"] += observe.request_count(snapshot, None, "put")
        out[n.container]["conditional_write_errors"] += observe.request_count(snapshot, None, "put", "error")
    return out


def _log_count(container, pattern):
    rc, out, _ = _docker_exec(container, ["sh", "-c",
                              f"grep -a -c '{pattern}' /var/log/clickhouse-server/clickhouse-server.log"
                              f" /var/log/clickhouse-server/clickhouse-server.err.log; true"], 60)
    total = 0
    for line in out.splitlines():
        tail = line.rsplit(":", 1)[-1]
        if tail.strip().isdigit():
            total += int(tail)
    return total


@register
class S53DdlStormSharedCatalog(Scenario):
    name = "S53"
    title = "DDL storm from three servers against a grown shared catalog"
    priority = "P0"
    compose_variant = "scn3"

    param_table = {
        "dev": {"catalog_target_kb": 400, "max_prefill_tables": 1500, "prefill_threads": 3,
                "storm_s": 600, "threads_per_server": 3, "ddl_timeout_s": 180, "converge_s": 240},
        "ci": {"catalog_target_kb": 800, "max_prefill_tables": 3000, "prefill_threads": 3,
               "storm_s": 1200, "threads_per_server": 4, "ddl_timeout_s": 180, "converge_s": 300},
        "full": {"catalog_target_kb": 1100, "max_prefill_tables": 4500, "prefill_threads": 3,
                 "storm_s": 3600, "threads_per_server": 4, "ddl_timeout_s": 180, "converge_s": 600},
    }

    def run(self, ctx, result):
        p = ctx.params
        nodes = ctx.cluster.nodes()
        if len(nodes) < 3:
            result.add(Verdict.inconclusive(
                "three servers on one pool", "3 servers", f"only {len(nodes)} server(s) configured"))
            return
        nodes = nodes[:3]
        ddl_timeout_s = int(p["ddl_timeout_s"])
        target_bytes = int(p["catalog_target_kb"]) * 1024

        # (1) Grow the catalog with distributed creates, a few threads at a time.
        prefill_count = [0]
        prefill_lock = threading.Lock()
        prefill_errors = []
        stop_prefill = threading.Event()

        def _prefill_thread(tid):
            node = nodes[tid % 3]
            while not stop_prefill.is_set():
                with prefill_lock:
                    if prefill_count[0] >= int(p["max_prefill_tables"]):
                        return
                    prefill_count[0] += 1
                    n = prefill_count[0]
                try:
                    node.command(f"CREATE TABLE IF NOT EXISTS {_PREFIX}_pre_{n} ON CLUSTER {_CLUSTER} {_TABLE_DDL}",
                                 timeout=ddl_timeout_s + 90,
                                 settings={"distributed_ddl_task_timeout": ddl_timeout_s})
                except Exception as e:
                    with prefill_lock:
                        prefill_errors.append(f"{_PREFIX}_pre_{n}: {str(e)[:300]}")
                    if len(prefill_errors) > 20:
                        stop_prefill.set()

        threads = [threading.Thread(target=_prefill_thread, args=(i,), daemon=True)
                   for i in range(int(p["prefill_threads"]))]
        for t in threads:
            t.start()
        t_pre = time.monotonic()
        last_log = 0.0
        while any(t.is_alive() for t in threads):
            time.sleep(5)
            size = _catalog_bytes()
            if size is not None and size >= target_bytes:
                stop_prefill.set()
            if time.monotonic() - last_log > 30:
                ctx.log(f"S53 prefill: {prefill_count[0]} tables, catalog {size} bytes")
                last_log = time.monotonic()
        for t in threads:
            t.join()
        start_size = _catalog_bytes()
        result.observations["prefill_tables_started"] = prefill_count[0]
        result.observations["prefill_seconds"] = round(time.monotonic() - t_pre, 1)
        result.observations["prefill_errors"] = prefill_errors[:20]
        result.observations["catalog_bytes_start"] = start_size
        ctx.log(f"S53 prefill done: {prefill_count[0]} tables in {time.monotonic() - t_pre:.0f}s, "
                f"catalog {start_size} bytes")
        if start_size is None:
            result.add(Verdict.inconclusive("catalog size measured", "bytes of the catalog object",
                                            "the RustFS probe returned nothing"))
        elif start_size < target_bytes:
            result.add(Verdict.inconclusive(
                "catalog grown to the target before the storm", f">= {target_bytes} bytes",
                f"{start_size} bytes after {prefill_count[0]} tables: a smaller catalog makes the storm a weaker "
                f"reproduction of the CI failure"))
        else:
            result.add(Verdict.check("catalog grown to the target before the storm",
                                     f">= {target_bytes} bytes", f"{start_size} bytes", True))
        if prefill_errors:
            result.add(Verdict.check("prefill statements succeeded", "0 errors",
                                     f"{len(prefill_errors)}: {prefill_errors[:2]}", False))

        # (2) The storm.
        events_before = _events_total(nodes)
        sizes = []
        sampler_stop = threading.Event()

        def _sampler():
            while not sampler_stop.is_set():
                s = _catalog_bytes()
                if s is not None:
                    sizes.append((round(time.monotonic() - t_storm, 1), s))
                sampler_stop.wait(10)

        rec = _Recorder()
        t_storm = time.monotonic()
        deadline = t_storm + int(p["storm_s"])
        workers = []
        for si, node in enumerate(nodes):
            for ti in range(int(p["threads_per_server"])):
                workers.append(threading.Thread(target=_worker, daemon=True,
                                                args=(node, si + 1, ti + 1, deadline, rec, ddl_timeout_s)))
        smp = threading.Thread(target=_sampler, daemon=True)
        smp.start()
        for w in workers:
            w.start()
        ctx.log(f"S53 storm: {len(workers)} client threads for {p['storm_s']} s")
        for w in workers:
            w.join(int(p["storm_s"]) + ddl_timeout_s + 400)
        sampler_stop.set()
        smp.join(30)
        storm_s = time.monotonic() - t_storm
        end_size = _catalog_bytes()
        events_after = _events_total(nodes)

        # (3) Verdicts on the statements.
        by_kind = {}
        for kind, vals in rec.durations.items():
            vals = sorted(vals)
            by_kind[kind] = {"count": len(vals), "p50_s": round(_percentile(vals, 0.5), 2),
                             "p99_s": round(_percentile(vals, 0.99), 2), "max_s": round(vals[-1], 2)}
        result.observations["statements_total"] = rec.statements
        result.observations["statement_times_by_kind"] = by_kind
        result.observations["storm_seconds"] = round(storm_s, 1)
        result.observations["catalog_bytes_max"] = max([s for _, s in sizes], default=None)
        result.observations["catalog_bytes_end"] = end_size
        result.observations["catalog_size_series"] = sizes
        ctx.write_json("failed_statements.json", rec.failures)
        ctx.write_json("statement_times.json", rec.durations)

        converge = [f for f in rec.failures if "did not converge" in f["message"]]
        c210 = [f for f in rec.failures if f["code"] == 210 and f not in converge
                and not any(w in f["message"].lower() for w in _LEASE_WORDS)]
        others = [f for f in rec.failures if f not in converge and f not in c210]
        slow = [f for f in rec.failures if f["code"] == 159]
        over = sum(1 for k in ("create_on_cluster", "drop_on_cluster")
                   for d in rec.durations.get(k, []) if d >= ddl_timeout_s)

        def _first(fs):
            return "; ".join(f"[{f['server']} {f['kind']} {f['seconds']}s code {f['code']}] {f['message'][:220]}"
                             for f in fs[:3])

        result.add(Verdict.check("statements ran", "> 0", str(rec.statements), rec.statements > 0))
        result.add(Verdict.check("no statement fails with 'did not converge'", "0",
                                 f"{len(converge)} of {rec.statements}", not converge, _first(converge)))
        result.add(Verdict.check("no statement fails with code 210 unless it names a fence or lease", "0",
                                 str(len(c210)), not c210, _first(c210)))
        result.add(Verdict.check("no other statement failure", "0", str(len(others)), not others,
                                 _first(others)))
        result.add(Verdict.check("every distributed statement ends inside its DDL timeout",
                                 f"0 statements >= {ddl_timeout_s} s and no code 159",
                                 f"{over} slow, {len(slow)} with code 159", over == 0 and not slow,
                                 _first(slow)))

        log_hits = {n.container: _log_count(n.container, "did not converge") for n in nodes}
        result.observations["log_did_not_converge"] = log_hits
        result.add(Verdict.check("no server log line says 'did not converge'", "0 in every log",
                                 str(log_hits), not any(log_hits.values())))
        lease_err = {n.container: _log_count(n.container, "<Error>.*[Ll]ease") for n in nodes}
        result.observations["log_lease_errors"] = lease_err
        result.add(Verdict.check("no <Error> line about a lease", "0 in every log", str(lease_err),
                                 not any(lease_err.values())))

        # Conflict counters.
        deltas = {c: {e: events_after[c][e] - events_before[c][e] for e in _COUNTS} for c in events_after}
        total = {e: sum(d[e] for d in deltas.values()) for e in _COUNTS}
        result.observations["conflict_event_deltas"] = deltas
        ddl_count = sum(len(v) for k, v in rec.durations.items() if k != "insert")
        lost = total["other_cas_conflict"]
        per_stmt = lost / ddl_count if ddl_count else None
        result.add(Verdict.reported(
            "lost conditional writes of non-blob, non-manifest, non-ref keys (other/compare_and_swap/conflict)",
            "recorded",
            f"total {lost} over {ddl_count} create/drop statements ({per_stmt:.2f} per statement)"
            if per_stmt is not None else f"total {lost}, no create/drop statements",
            "source: `cas_requests_total` cells of the three servers; the cell covers the catalog and any "
            "other such key, so it bounds the lost catalog races from above. The per-statement distribution "
            "is not available: `system.query_log` carries no per-query count of these writes"))
        result.add(Verdict.reported(
            "catalog size", "recorded",
            f"start {start_size} B, max {result.observations['catalog_bytes_max']} B, end {end_size} B"))
        result.add(Verdict.reported(
            "statement times", "recorded", str(by_kind),
            f"{storm_s:.0f} s storm, {len(workers)} client threads, {rec.statements} statements"))
        result.add(Verdict.reported("conflict counters, all servers", "recorded", str(total)))

        # (4) Servers agree on the table set, once the DDL queues drain.
        deadline_c = time.monotonic() + int(p["converge_s"])
        sets = {}
        while True:
            sets = {}
            for n in nodes:
                try:
                    sets[n.container] = n.query(
                        f"SELECT count(), cityHash64(arrayStringConcat(groupArray(name), ',')) FROM "
                        f"(SELECT name FROM system.tables WHERE database = currentDatabase() "
                        f"AND name LIKE '{_PREFIX}_%' ORDER BY name)")
                except Exception as e:
                    sets[n.container] = f"ERROR {e}"[:200]
            if len(set(sets.values())) == 1 and not any(v.startswith("ERROR") for v in sets.values()):
                break
            if time.monotonic() > deadline_c:
                break
            time.sleep(5)
        agree = len(set(sets.values())) == 1 and not any(v.startswith("ERROR") for v in sets.values())
        result.add(Verdict.check("all servers agree on the set of tables", "equal count and hash",
                                 str(sets), agree))
        try:
            pending = nodes[0].scalar("SELECT count() FROM system.distributed_ddl_queue WHERE status != 'Finished'")
            result.observations["ddl_queue_unfinished_at_end"] = pending
        except Exception as e:
            result.observations["ddl_queue_unfinished_at_end"] = f"unavailable: {e}"[:200]

        # (5) Pool end checkpoint: fsck, GC fixpoint, event audit.
        _common.standard_end(ctx, result, [], table_filter=f"table LIKE '{_PREFIX}_%'", optimize=False)
