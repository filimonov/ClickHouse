"""S56: graceful stop of a server while a background merge or mutation is uploading its part.

Two `ReplicatedMergeTree` tables on both servers, merges stopped on the first server so that the second one
does the work. The output of a merge (table 1, from the replication queue) and of a mutation (table 2) is
uploaded under the server-wide write limit of the second server. 20 s into the upload the second server is
stopped with `docker stop` (`SIGTERM`), the limit is lifted while it is down, it is started again, and the
merge or mutation must complete. No client connection is open during the stop.

Thresholds: the exit comes within 15 s of `SIGTERM` (param `stop_to_exit_max_s`), with exit code 0 and without
"Will shutdown forcefully" in the log. Measured on the upload-stop build (tree d07d70e77e5, acceptance run of
2026-11-29): 4.2 to 6.7 s for merges and mutations, `MergeTree` and `ReplicatedMergeTree`, local and S3
staging, exit code 0; a build without upload cancellation waits for the upload (62.6 s and 65.7 s here).
Recorded: seconds from `docker start` to the first answer (1.0 to 2.0 s in that run). Hard verdicts, per
case, on every build: no active-part loss (the table equals its oracle on both replicas once the work is
done, with one active part), no detached part, `CHECK TABLE`, and the common end checkpoint.
"""

import os
import re
import subprocess
import tempfile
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
_LOG = "/var/log/clickhouse-server/clickhouse-server.log"


def _gen(seed, rows):
    return (f"SELECT number AS k, reinterpretAsString(sipHash128(number, {seed}, 0)) AS a, "
            f"arrayStringConcat(arrayMap(i -> reinterpretAsString(sipHash128(number, {seed}, 1 + i)), range(60))) AS b "
            f"FROM numbers({rows})")


def _checksum(node, source, b_expr="b"):
    out = node.query(f"SELECT count(), sum(cityHash64(k, a, {b_expr})) FROM {source}").strip()
    count, total = out.split("\t")
    return int(count), int(total)


def _limit_xml(bps):
    return (f"<clickhouse><max_remote_write_network_bandwidth_for_server>{bps}"
            f"</max_remote_write_network_bandwidth_for_server></clickhouse>")


def _set_server_limit(node, bps):
    subprocess.run(["docker", "exec", "-i", node.container, "sh", "-c",
                    "cat > /etc/clickhouse-server/config.d/zz_limit.xml"],
                   input=_limit_xml(bps), text=True, check=True, timeout=30)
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


def _write_limit_into_stopped_container(container, bps):
    """`docker cp` works on a stopped container; the limit is lifted before the server starts again."""
    with tempfile.NamedTemporaryFile("w", suffix=".xml", delete=False) as f:
        f.write(_limit_xml(bps))
        name = f.name
    os.chmod(name, 0o644)
    try:
        subprocess.run(["docker", "cp", name, f"{container}:/etc/clickhouse-server/config.d/zz_limit.xml"],
                       check=True, capture_output=True, timeout=60)
    finally:
        os.unlink(name)


def _throttled(node):
    return int(node.scalar("SELECT value FROM system.events WHERE event = 'RemoteWriteThrottlerBytes'") or 0)


def _docker(*argv, timeout_s=400):
    return subprocess.run(["docker", *argv], capture_output=True, text=True, timeout=timeout_s)


def _task_running(node, table, mutation):
    return int(node.scalar(f"SELECT count() FROM system.merges WHERE database = currentDatabase() "
                           f"AND table = '{table}' AND {'is_mutation' if mutation else 'NOT is_mutation'}")) > 0


@register
class S56RestartMidMergeUpload(Scenario):
    name = "S56"
    title = "graceful server stop while a merge or mutation is uploading"
    priority = "P1"

    param_table = {
        "dev": {"parts": 4, "part_mb": 100, "mutation_rows_k": 440, "limit_bps": 5000000, "into_upload_s": 20,
                "stop_grace_s": 300, "stop_to_exit_max_s": 15, "finish_timeout_s": 900,
                "seed": 5600},
    }

    def _case(self, ctx, result, kind):
        p = ctx.params
        n1, n2 = ctx.cluster.node1, ctx.cluster.node2      # n2 does the work and is restarted
        mutation = kind == "mutation"
        table = "s56_u" if mutation else "s56_m"
        label = kind
        for n in (n1, n2):
            n.command(f"CREATE TABLE {table} (k UInt64, a String CODEC(NONE), b String CODEC(NONE)) "
                      f"ENGINE = ReplicatedMergeTree('/clickhouse/tables/{table}', '{{replica}}') ORDER BY k "
                      f"SETTINGS storage_policy = 'ca', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0")
        n1.command(f"SYSTEM STOP MERGES {table}")
        n2.command(f"SYSTEM STOP MERGES {table}")
        if mutation:
            rows = int(p["mutation_rows_k"]) * 1000
            gens = [_gen(int(p["seed"]) + 50, rows)]
            expected = _checksum(n2, f"({gens[0]})", "reverse(b)")
        else:
            rows = int(p["part_mb"]) * 1024
            gens = [_gen(int(p["seed"]) + i, rows) for i in range(int(p["parts"]))]
            parts = [_checksum(n2, f"({g})") for g in gens]
            expected = (sum(c for c, _ in parts), sum(t for _, t in parts) % (1 << 64))
        for g in gens:
            n2.command(f"INSERT INTO {table} {g}", timeout=900, settings=dict(_INSERT_SETTINGS))
        n1.command(f"SYSTEM SYNC REPLICA {table}", timeout=900)

        limit = int(p["limit_bps"])
        _set_server_limit(n2, limit)
        base_bytes = _throttled(n2)
        n2.command(f"SYSTEM START MERGES {table}")
        if mutation:
            n2.command(f"ALTER TABLE {table} UPDATE b = reverse(b) WHERE 1", settings={"mutations_sync": 0})
        else:
            n2.command(f"OPTIMIZE TABLE {table}", settings={"alter_sync": 0, "optimize_throw_if_noop": 1})
        t_wait = time.monotonic()
        t_up = None
        while time.monotonic() - t_wait < 300:
            if _throttled(n2) - base_bytes >= _BURST_BYTES and _task_running(n2, table, mutation):
                t_up = time.monotonic()
                break
            time.sleep(0.5)
        if t_up is None:
            result.add(Verdict.inconclusive(f"{label}: the upload started", "throttled bytes >= 4 MiB while the task "
                                            "runs", "no upload in 300 s"))
            return
        time.sleep(float(p["into_upload_s"]))
        if not _task_running(n2, table, mutation):
            result.add(Verdict.inconclusive(f"{label}: the task was still uploading when the stop was due",
                                            "task running", "it ended first"))
            return
        sent = _throttled(n2) - base_bytes

        # (1) SIGTERM, no client connection open.
        offset = int(_docker("exec", n2.container, "sh", "-c", f"wc -l < {_LOG}").stdout.strip() or 0)
        t0 = time.monotonic()
        _docker("stop", "-t", str(int(p["stop_grace_s"])), n2.container, timeout_s=int(p["stop_grace_s"]) + 120)
        exit_s = time.monotonic() - t0
        exit_code = _docker("inspect", "-f", "{{.State.ExitCode}}", n2.container).stdout.strip()
        _write_limit_into_stopped_container(n2.container, 0)
        t1 = time.monotonic()
        _docker("start", n2.container)
        answered = None
        while time.monotonic() - t1 < 240:
            try:
                n2.scalar("SELECT 1")
                answered = time.monotonic() - t1
                break
            except Exception:
                time.sleep(0.5)
        if answered is None:
            ctx.write_text(f"docker_logs_{kind}.txt", _docker("logs", "--tail", "80", n2.container).stderr[-6000:])
        lines = []
        if answered is not None:
            lines = _docker("exec", n2.container, "sh", "-c", f"tail -n +{offset + 1} {_LOG}",
                            timeout_s=120).stdout.splitlines()
        forced_log = any("Will shutdown forcefully" in l for l in lines)
        forced = exit_code == "137" or forced_log
        result.observations[f"{kind}_measured"] = {
            "binary": os.environ.get("SCN_BINARY"), "throttled_bytes_at_stop": sent,
            "stop_to_exit_s": round(exit_s, 1), "exit_code": exit_code, "forced": forced,
            "start_to_answer_s": None if answered is None else round(answered, 1)}
        result.add(Verdict.reported(
            f"{label}: SIGTERM to exit, forced exit, start to first answer", "see the threshold checks below",
            f"{exit_s:.1f} s, exit code {exit_code}, forced: {forced}, "
            f"{'no answer in 240 s' if answered is None else f'{answered:.1f} s'}",
            f"{sent} bytes of the output sent at the stop; 'Will shutdown forcefully' in the log: {forced_log}"))
        limit_s = float(p["stop_to_exit_max_s"])
        result.add(Verdict.check(f"{label}: SIGTERM to exit within {limit_s:g} s", f"<= {limit_s:g} s",
                                 f"{exit_s:.1f} s", exit_s <= limit_s))
        result.add(Verdict.check(f"{label}: orderly exit", "exit code 0 and no 'Will shutdown forcefully' in the log",
                                 f"exit code {exit_code}, forced line: {forced_log}",
                                 exit_code == "0" and not forced_log))
        result.add(Verdict.check(f"{label}: the server answers after the start", "an answer within 240 s",
                                 "none" if answered is None else f"{answered:.1f} s", answered is not None))
        if answered is None:
            return

        # (2) The work completes.
        n1.command(f"SYSTEM START MERGES {table}")
        deadline = time.monotonic() + float(p["finish_timeout_s"])
        done = False
        while time.monotonic() < deadline:
            try:
                if mutation:
                    open_ = int(n2.scalar(f"SELECT count() FROM system.mutations WHERE database = currentDatabase() "
                                          f"AND table = '{table}' AND NOT is_done"))
                    done = open_ == 0
                else:
                    done = int(n2.scalar(f"SELECT count() FROM system.parts WHERE database = currentDatabase() "
                                         f"AND table = '{table}' AND active")) == 1
                if done:
                    break
            except QueryError:
                pass
            time.sleep(2)
        result.add(Verdict.check(f"{label}: the {'mutation' if mutation else 'merge'} completes after the start",
                                 "done within the timeout", "done" if done else "not done", done))
        for n in (n1, n2):
            n.command(f"SYSTEM SYNC REPLICA {table}", timeout=900)
        for n in (n1, n2):
            got = _checksum(n, table)
            result.add(Verdict.check(f"{label}: {n.container} equals the oracle", str(expected), str(got),
                                     got == expected))
        detached = int(n2.scalar(f"SELECT count() FROM system.detached_parts WHERE database = currentDatabase() "
                                 f"AND table = '{table}'"))
        active = int(n2.scalar(f"SELECT count() FROM system.parts WHERE database = currentDatabase() "
                               f"AND table = '{table}' AND active"))
        result.add(Verdict.check(f"{label}: one active part and no detached part", "1 / 0", f"{active} / {detached}",
                                 active == 1 and detached == 0))
        check = n2.query(f"CHECK TABLE {table}", settings={"check_query_single_value_result": 1}).strip()
        result.add(Verdict.check(f"{label}: CHECK TABLE", "1", check, check == "1"))

    def run(self, ctx, result):
        result.observations["binary"] = os.environ.get("SCN_BINARY")
        self._case(ctx, result, "merge")
        self._case(ctx, result, "mutation")
        _common.standard_end(ctx, result, ["s56_m", "s56_u"], table_filter="table LIKE 's56_%'", optimize=False)
