"""S54: `SYSTEM STOP MERGES` while a merge's part body is still going out.

Several parts of fresh incompressible content are merged. The merge output is uploaded under the server-wide
write limit, so the upload takes minutes. 20 s into the upload `SYSTEM STOP MERGES <table>` is issued, 60 s
later `SYSTEM START MERGES`, and the merge is let finish. Run for `MergeTree` (the merge is started by
`OPTIMIZE TABLE`, which keeps a client connection) and for `ReplicatedMergeTree` (the merge comes from the
queue; the second replica has merges stopped, so the first one merges).

Threshold: the merge task ends within 10 s of `SYSTEM STOP MERGES` (param `stop_to_end_max_s`). Measured on
the upload-stop build (tree d07d70e77e5, acceptance run of 2026-11-29): 2.1 to 2.9 s for `MergeTree` and
`ReplicatedMergeTree`, local and S3 staging. A build without upload cancellation runs the upload to its end
(107.5 s here) and fails this check.

Hard verdicts, per engine, on every build: the table equals the oracle (count and checksum of the generating
queries) once the merge finished, and has one active part; `CHECK TABLE`; the same merge starts at most twice
inside the 60 s stop (`MergePartsStart` rows of `system.part_log`); the common end checkpoint. Recorded: seconds
from `STOP MERGES` to the end of the merge (its row leaving `system.merges`), merge starts inside the stop
and the `MergeParts` rows with an error there.
"""

import os
import re
import subprocess
import threading
import time

from soak.cluster import QueryError

from ..framework.base import Scenario, register
from ..framework.report import Verdict
from . import _common

_INSERT_SETTINGS = {
    "max_threads": 1, "max_insert_threads": 1, "min_insert_block_size_rows": 2000000,
    "min_insert_block_size_bytes": 4000000000, "max_insert_block_size": 2000000, "max_block_size": 65536,
}
_BURST_BYTES = 4 * 1024 * 1024


def _gen(seed, rows):
    return (f"SELECT number AS k, "
            f"arrayStringConcat(arrayMap(i -> reinterpretAsString(sipHash128(number, {seed}, i)), range(32))) AS a, "
            f"arrayStringConcat(arrayMap(i -> reinterpretAsString(sipHash128(number, {seed}, 100 + i)), range(32))) AS b "
            f"FROM numbers({rows})")


def _checksum(node, source):
    out = node.query(f"SELECT count(), sum(cityHash64(k, a, b)) FROM {source}").strip()
    count, total = out.split("\t")
    return int(count), int(total)


def _code_of(body):
    m = re.search(r"Code: (\d+)", body or "")
    return int(m.group(1)) if m else None


def _set_server_limit(node, bps):
    xml = (f"<clickhouse><max_remote_write_network_bandwidth_for_server>{bps}"
           f"</max_remote_write_network_bandwidth_for_server></clickhouse>")
    subprocess.run(["docker", "exec", "-i", node.container, "sh", "-c",
                    "cat > /etc/clickhouse-server/config.d/zz_limit.xml"],
                   input=xml, text=True, check=True, timeout=30)
    node.command("SYSTEM RELOAD CONFIG")
    deadline = time.monotonic() + 30
    while True:
        got = node.scalar("SELECT value FROM system.server_settings "
                          "WHERE name = 'max_remote_write_network_bandwidth_for_server'")
        if got == str(bps):
            return
        if time.monotonic() > deadline:
            raise RuntimeError(f"server limit is {got}, wanted {bps}")
        time.sleep(1)


class _Stmt(threading.Thread):
    def __init__(self, node, sql, settings=None, timeout_s=1200):
        super().__init__(daemon=True)
        self.node, self.sql, self.settings, self.timeout_s = node, sql, settings, timeout_s
        self.t_end = None
        self.error = None

    def run(self):
        try:
            self.node.command(self.sql, timeout=self.timeout_s, settings=self.settings)
        except QueryError as e:
            self.error = {"code": _code_of(e.body), "message": (e.body or "").strip()[:400]}
        except Exception as e:
            self.error = {"code": None, "message": f"{type(e).__name__}: {e}"[:400]}
        self.t_end = time.monotonic()


def _throttled(node):
    return int(node.scalar("SELECT value FROM system.events WHERE event = 'RemoteWriteThrottlerBytes'") or 0)


def _merge_running(node, table):
    return int(node.scalar(f"SELECT count() FROM system.merges WHERE database = currentDatabase() "
                           f"AND table = '{table}'")) > 0


def _active_parts(node, table):
    return int(node.scalar(f"SELECT count() FROM system.parts WHERE database = currentDatabase() "
                           f"AND table = '{table}' AND active"))


@register
class S54StopMergesMidUpload(Scenario):
    name = "S54"
    title = "SYSTEM STOP MERGES while a merge's part is still uploading"
    priority = "P1"

    param_table = {
        "dev": {"parts": 6, "part_mb": 100, "limit_bps": 5000000, "into_upload_s": 20, "stop_s": 60,
                "stop_to_end_max_s": 10,
                "finish_timeout_s": 900, "seed": 5400},
    }

    def _one_engine(self, ctx, result, engine):
        p = ctx.params
        n1, n2 = ctx.cluster.node1, ctx.cluster.node2
        table = "s54_rmt" if engine == "ReplicatedMergeTree" else "s54_mt"
        label = engine
        rows = int(p["part_mb"]) * 1024
        seeds = [int(p["seed"]) + (100 if engine == "ReplicatedMergeTree" else 0) + i for i in range(int(p["parts"]))]
        nodes = [n2, n1] if engine == "ReplicatedMergeTree" else [n2]
        ddl_engine = ("ReplicatedMergeTree('/clickhouse/tables/s54_rmt', '{replica}')"
                      if engine == "ReplicatedMergeTree" else "MergeTree")
        for n in nodes:
            n.command(f"CREATE TABLE {table} (k UInt64, a String CODEC(NONE), b String CODEC(NONE)) "
                      f"ENGINE = {ddl_engine} ORDER BY k SETTINGS storage_policy = 'ca', "
                      f"min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0")
            n.command(f"SYSTEM STOP MERGES {table}")
        oracles = [_checksum(n2, f"({_gen(s, rows)})") for s in seeds]
        expected = (sum(c for c, _ in oracles), sum(t for _, t in oracles) % (1 << 64))
        for s in seeds:
            n2.command(f"INSERT INTO {table} {_gen(s, rows)}", timeout=900, settings=dict(_INSERT_SETTINGS))
        if _active_parts(n2, table) != len(seeds):
            result.add(Verdict.inconclusive(f"{label}: the table holds one part per INSERT before the merge",
                                            str(len(seeds)), str(_active_parts(n2, table))))
            return
        body_bytes = int(n2.scalar(f"SELECT sum(bytes_on_disk) FROM system.parts WHERE database = currentDatabase() "
                                   f"AND table = '{table}' AND active"))
        limit = int(p["limit_bps"])
        _set_server_limit(n2, limit)

        # (1) Start the merge, wait until its output is going out, then 20 s more.
        t_before = n2.scalar("SELECT toString(now64(6))")
        base_bytes = _throttled(n2)
        n2.command(f"SYSTEM START MERGES {table}")
        opt = _Stmt(n2, f"OPTIMIZE TABLE {table}", {"alter_sync": 0, "optimize_throw_if_noop": 1})
        opt.start()
        t_up = None
        t_wait = time.monotonic()
        while time.monotonic() - t_wait < 300:
            if _throttled(n2) - base_bytes >= _BURST_BYTES and _merge_running(n2, table):
                t_up = time.monotonic()
                break
            time.sleep(0.5)
        if t_up is None:
            result.add(Verdict.inconclusive(f"{label}: the merge's upload started", "throttled bytes >= 4 MiB "
                                            "while the merge runs", f"no upload in 300 s; OPTIMIZE: {opt.error}"))
            return
        time.sleep(float(p["into_upload_s"]))
        if not _merge_running(n2, table):
            result.add(Verdict.inconclusive(f"{label}: the merge was still uploading when STOP MERGES was due",
                                            "merge running", "the merge ended first"))
            return
        sent_at_stop = _throttled(n2) - base_bytes

        # (2) STOP MERGES, watch the merge for the stop window.
        t_stop_ts = n2.scalar("SELECT toString(now64(6))")
        t_stop = time.monotonic()
        n2.command(f"SYSTEM STOP MERGES {table}")
        stop_returned_s = time.monotonic() - t_stop
        merge_gone_s = None
        while time.monotonic() - t_stop < float(p["stop_s"]):
            if merge_gone_s is None and not _merge_running(n2, table):
                merge_gone_s = time.monotonic() - t_stop
            time.sleep(0.5)
        t_start_ts = n2.scalar("SELECT toString(now64(6))")
        n2.command(f"SYSTEM START MERGES {table}")

        # (3) Let the merge finish; a cut merge is asked for again.
        deadline = time.monotonic() + float(p["finish_timeout_s"])
        asked_again = 0
        last_ask = time.monotonic()
        while time.monotonic() < deadline:
            running = _merge_running(n2, table)
            if merge_gone_s is None and not running:
                merge_gone_s = time.monotonic() - t_stop
            parts = _active_parts(n2, table)
            if parts == 1 and not running:
                break
            if not running and parts > 1 and opt.t_end is not None and time.monotonic() - last_ask > 20:
                opt = _Stmt(n2, f"OPTIMIZE TABLE {table}", {"alter_sync": 0, "optimize_throw_if_noop": 1})
                opt.start()
                asked_again += 1
                last_ask = time.monotonic()
            time.sleep(1)
        finished = _active_parts(n2, table) == 1
        if engine == "ReplicatedMergeTree":
            n1.command(f"SYSTEM START MERGES {table}")
            n1.command(f"SYSTEM SYNC REPLICA {table}", timeout=900)
        n2.command("SYSTEM FLUSH LOGS")
        rows_log = n2.query(
            f"SELECT event_type, error, round(duration_ms / 1000, 1), toString(event_time_microseconds) "
            f"FROM system.part_log WHERE database = currentDatabase() AND table = '{table}' "
            f"AND event_type IN ('MergeParts', 'MergePartsStart') ORDER BY event_time_microseconds").strip()
        ctx.write_text(f"part_log_{table}.tsv", rows_log)
        starts_after_stop = n2.query(
            f"SELECT toString(event_time_microseconds) FROM system.part_log WHERE database = currentDatabase() "
            f"AND table = '{table}' AND event_type = 'MergePartsStart' "
            f"AND event_time_microseconds >= toDateTime64('{t_stop_ts}', 6) ORDER BY event_time_microseconds"
        ).split()
        starts_after_stop = [f"{d} {t}" for d, t in zip(starts_after_stop[::2], starts_after_stop[1::2])]
        attempts_in_stop = int(n2.scalar(
            f"SELECT count() FROM system.part_log WHERE database = currentDatabase() AND table = '{table}' "
            f"AND event_type = 'MergePartsStart' AND event_time_microseconds >= toDateTime64('{t_stop_ts}', 6) "
            f"AND event_time_microseconds < toDateTime64('{t_start_ts}', 6)"))
        cut_errors = int(n2.scalar(
            f"SELECT count() FROM system.part_log WHERE database = currentDatabase() AND table = '{table}' "
            f"AND event_type = 'MergeParts' AND error != 0 "
            f"AND event_time_microseconds >= toDateTime64('{t_stop_ts}', 6) "
            f"AND event_time_microseconds < toDateTime64('{t_start_ts}', 6)"))
        merge_rows_total = int(n2.scalar(
            f"SELECT count() FROM system.part_log WHERE database = currentDatabase() AND table = '{table}' "
            f"AND event_type = 'MergeParts'"))
        errors_total = int(n2.scalar(
            f"SELECT count() FROM system.part_log WHERE database = currentDatabase() AND table = '{table}' "
            f"AND event_type = 'MergeParts' AND error != 0"))
        result.observations[f"{table}_measured"] = {
            "binary": os.environ.get("SCN_BINARY"), "merged_bytes": body_bytes, "limit_bps": limit,
            "throttled_bytes_at_stop": sent_at_stop, "stop_returned_s": round(stop_returned_s, 3),
            "stop_to_merge_end_s": None if merge_gone_s is None else round(merge_gone_s, 1),
            "stop_at": t_stop_ts, "start_merges_at": t_start_ts, "merge_starts_after_stop": starts_after_stop,
            "merge_starts_in_stop_window": attempts_in_stop, "merge_error_rows_in_stop_window": cut_errors,
            "merge_rows_total": merge_rows_total, "merge_rows_with_error_total": errors_total,
            "merge_asked_again": asked_again}
        result.add(Verdict.reported(
            f"{label}: seconds from STOP MERGES to the end of the merge", "see the threshold check below",
            "n/a (merge never left system.merges)" if merge_gone_s is None else f"{merge_gone_s:.1f} s",
            f"STOP returned in {stop_returned_s * 1000:.0f} ms; {sent_at_stop} of {body_bytes} bytes sent at the "
            f"stop; merge starts in the stop window {attempts_in_stop} (MergeParts error rows there: {cut_errors}); "
            f"{merge_rows_total} MergeParts rows in all, {errors_total} with an error; merge asked again: {asked_again} time(s)"))
        limit_s = float(p["stop_to_end_max_s"])
        result.add(Verdict.check(f"{label}: the merge task ends within {limit_s:g} s of STOP MERGES",
                                 f"<= {limit_s:g} s", "n/a" if merge_gone_s is None else f"{merge_gone_s:.1f} s",
                                 merge_gone_s is not None and merge_gone_s <= limit_s))
        result.add(Verdict.check(f"{label}: the merge started at most twice inside the stop window",
                                 "<= 2 MergePartsStart rows", str(attempts_in_stop), attempts_in_stop <= 2,
                                 f"starts after the stop: {starts_after_stop}"))
        result.add(Verdict.check(f"{label}: the merge finished", "one active part", str(_active_parts(n2, table)),
                                 finished))
        got = _checksum(n2, table)
        result.add(Verdict.check(f"{label}: the table equals the oracle after the merge", str(expected), str(got),
                                 got == expected))
        if engine == "ReplicatedMergeTree":
            got1 = _checksum(n1, table)
            result.add(Verdict.check(f"{label}: the second replica equals the oracle", str(expected), str(got1),
                                     got1 == expected))
        check = n2.query(f"CHECK TABLE {table}", settings={"check_query_single_value_result": 1}).strip()
        result.add(Verdict.check(f"{label}: CHECK TABLE", "1", check, check == "1"))
        _set_server_limit(n2, 0)

    def run(self, ctx, result):
        result.observations["binary"] = os.environ.get("SCN_BINARY")
        for engine in ("MergeTree", "ReplicatedMergeTree"):
            self._one_engine(ctx, result, engine)
        _common.standard_end(ctx, result, ["s54_rmt"], table_filter="table LIKE 's54_%'", optimize=False)
