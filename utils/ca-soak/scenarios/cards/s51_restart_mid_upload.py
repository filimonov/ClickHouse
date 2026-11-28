"""S51: graceful stop of a server while an `INSERT`'s part body is still going out.

An `INSERT` on the second server uploads a paced body (`max_remote_write_network_bandwidth` of the query).
While the body is going out, the container is stopped the way the suite restarts servers: `docker stop`,
which sends `SIGTERM`. A shutdown must cancel that upload instead of waiting minutes for it, and the next
start must find a released mount lease and no half-built part.

Hard verdicts: the server exits within `exit_bound_s` and its log has no "Will shutdown forcefully" and has
"Shut down storages"; after `docker start` it answers a query within `answer_bound_s` (a stale lease would
cost about a minute); the table has no active part and no detached part; a new `INSERT` succeeds and equals
its oracle; the common end checkpoint (fsck, forced GC). Recorded: seconds from `SIGTERM` to the exit, exit
code, seconds from `docker start` to the first answer.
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

_TABLE = "s51_t"
_INSERT_SETTINGS = {
    "max_threads": 1, "max_insert_threads": 1, "min_insert_block_size_rows": 2000000,
    "min_insert_block_size_bytes": 4000000000, "max_insert_block_size": 2000000, "max_block_size": 65536,
}
_BURST_BYTES = 4 * 1024 * 1024
_LOG = "/var/log/clickhouse-server/clickhouse-server.log"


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


class _Insert(threading.Thread):
    def __init__(self, node, sql, query_id, settings, timeout_s):
        super().__init__(daemon=True)
        self.node, self.sql, self.query_id = node, sql, query_id
        self.settings = dict(settings, query_id=query_id)
        self.timeout_s = timeout_s
        self.t_start = self.t_end = None
        self.error = None

    def run(self):
        self.t_start = time.monotonic()
        try:
            self.node.command(self.sql, timeout=self.timeout_s, settings=self.settings)
        except QueryError as e:
            self.error = {"code": _code_of(e.body), "message": (e.body or "").strip()[:500]}
        except Exception as e:
            self.error = {"code": None, "message": f"{type(e).__name__}: {e}"[:500]}
        self.t_end = time.monotonic()


def _wait_going_out(node, ins, body_bytes, timeout_s):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline and ins.is_alive():
        v = node.query(f"SELECT ProfileEvents['QueryRemoteWriteThrottlerBytes'] FROM system.processes "
                       f"WHERE query_id = '{ins.query_id}'").strip()
        if v and _BURST_BYTES <= int(v) < body_bytes // 2:
            return int(v)
        time.sleep(1.0)
    return None


def _docker(*argv, timeout_s=400):
    return subprocess.run(["docker", *argv], capture_output=True, text=True, timeout=timeout_s)


def _log_lines_after(container, offset):
    p = _docker("exec", container, "sh", "-c", f"tail -n +{offset + 1} {_LOG}", timeout_s=120)
    return p.stdout.splitlines()


@register
class S51RestartMidUpload(Scenario):
    name = "S51"
    title = "graceful server stop while an INSERT's part is still uploading"
    priority = "P0"

    param_table = {
        "dev": {"body_mb": 480, "limit_bps": 4000000, "going_out_timeout_s": 240, "settle_s": 15, "exit_bound_s": 30,
                "answer_bound_s": 15, "stop_grace_s": 300, "seed": 5100},
    }

    def run(self, ctx, result):
        p = ctx.params
        node = ctx.cluster.node2          # the restarted server; the first one keeps GC and fsck steady
        container = node.container
        rows = int(p["body_mb"]) * 1024
        body_bytes = rows * 1024
        gen = _gen(int(p["seed"]), rows)

        node.command(
            f"CREATE TABLE {_TABLE} (k UInt64, a String CODEC(NONE), b String CODEC(NONE)) ENGINE = MergeTree "
            f"ORDER BY k SETTINGS storage_policy = 'ca', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0")
        ins = _Insert(node, f"INSERT INTO {_TABLE} {gen}", "s51_paced",
                      dict(_INSERT_SETTINGS, max_remote_write_network_bandwidth=int(p["limit_bps"])), 900)
        ins.start()
        sent = _wait_going_out(node, ins, body_bytes, float(p["going_out_timeout_s"]))
        if sent is None:
            result.add(Verdict.inconclusive(
                "the upload was going out when the stop was due",
                f"{_BURST_BYTES} <= throttled bytes < {body_bytes // 2}",
                f"the INSERT ended or the wait timed out first: {ins.error}"))
            node.query("KILL QUERY WHERE query_id = 's51_paced' SYNC")
            return
        time.sleep(float(p["settle_s"]))
        sent = int(node.query(f"SELECT ProfileEvents['QueryRemoteWriteThrottlerBytes'] FROM system.processes "
                              f"WHERE query_id = 's51_paced'").strip() or 0)
        if not _BURST_BYTES <= sent < body_bytes // 2:
            result.add(Verdict.inconclusive(
                "the upload was still going out after the settle pause", f"{_BURST_BYTES} <= throttled < {body_bytes // 2}",
                f"{sent}: the INSERT ended first or is past half: {ins.error}"))
            return
        result.observations["throttled_bytes_at_stop"] = sent

        # (1) SIGTERM while the body goes out.
        offset = int(_docker("exec", container, "sh", "-c", f"wc -l < {_LOG}").stdout.strip() or 0)
        t0 = time.monotonic()
        _docker("stop", "-t", str(int(p["stop_grace_s"])), container, timeout_s=int(p["stop_grace_s"]) + 120)
        exit_s = time.monotonic() - t0
        state = _docker("inspect", "-f", "{{.State.ExitCode}}", container).stdout.strip()
        ins.join(60)
        result.observations["stop_to_exit_s"] = round(exit_s, 1)
        result.observations["exit_code"] = state
        result.observations["insert_error_after_stop"] = ins.error
        result.add(Verdict.check("the server exits within the bound after SIGTERM", f"<= {p['exit_bound_s']} s",
                                 f"{exit_s:.1f} s (exit code {state})", exit_s <= float(p["exit_bound_s"]),
                                 f"uploaded {sent} of {body_bytes} bytes at SIGTERM"))

        # (2) Start again; time to the first answer.
        t1 = time.monotonic()
        _docker("start", container)
        answered = None
        while time.monotonic() - t1 < 240:
            try:
                node.scalar("SELECT 1")
                answered = time.monotonic() - t1
                break
            except Exception:
                time.sleep(0.5)
        result.observations["start_to_answer_s"] = None if answered is None else round(answered, 1)
        result.add(Verdict.check("the server answers within the bound after the start", f"<= {p['answer_bound_s']} s",
                                 "no answer in 240 s" if answered is None else f"{answered:.1f} s",
                                 answered is not None and answered <= float(p["answer_bound_s"]),
                                 "a stale mount lease would cost about a minute"))
        if answered is None:
            return

        lines = _log_lines_after(container, offset)
        forced = [l for l in lines if "Will shutdown forcefully" in l]
        storages = [l for l in lines if "Shut down storages" in l]
        result.add(Verdict.check("no forced shutdown in the server log", "0 lines 'Will shutdown forcefully'",
                                 f"{len(forced)}", not forced, forced[0][:300] if forced else ""))
        result.add(Verdict.check("the storages were shut down", "'Shut down storages' present",
                                 f"{len(storages)} lines", bool(storages)))
        ctx.write_text("server_log_after_stop.txt", "\n".join(lines[:4000]))

        # (3) State after the start.
        active = int(node.scalar(f"SELECT count() FROM system.parts WHERE database = currentDatabase() "
                                 f"AND table = '{_TABLE}' AND active"))
        detached = int(node.scalar(f"SELECT count() FROM system.detached_parts WHERE database = currentDatabase() "
                                   f"AND table = '{_TABLE}'"))
        result.add(Verdict.check("no active and no detached part after the start", "0 / 0",
                                 f"{active} / {detached}", active == 0 and detached == 0))

        small_rows = 16 * 1024
        small = _gen(int(p["seed"]) + 1, small_rows)
        expected = _checksum(node, f"({small})")
        try:
            node.command(f"INSERT INTO {_TABLE} {small}", timeout=300)
            ok = None
        except Exception as e:
            ok = str(e)[:300]
        result.add(Verdict.check("a new INSERT succeeds", "no error", str(ok), ok is None))
        got = _checksum(node, _TABLE)
        result.add(Verdict.check("the table equals the oracle of the new INSERT", str(expected), str(got),
                                 got == expected))
        check = node.query(f"CHECK TABLE {_TABLE}", settings={"check_query_single_value_result": 1}).strip()
        result.add(Verdict.check("CHECK TABLE", "1", check, check == "1"))

        _common.standard_end(ctx, result, [], table_filter="table LIKE 's51_%'", optimize=False)
