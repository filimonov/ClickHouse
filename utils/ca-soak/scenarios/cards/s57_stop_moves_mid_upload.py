"""S57: a background move of a part onto the CAS volume, cut by `SYSTEM STOP MOVES` and by a server stop.

A `MergeTree` table has a storage policy with a hot local volume and a cold volume on the CAS disk. A 480 MB
part of fresh incompressible content lands on the local volume (the cold volume sets
`perform_ttl_move_on_insert = 0`, so the INSERT itself does not move it). Its TTL says the part belongs on the
CAS disk, so the background mover carries it over; the upload runs under the server-wide write limit
(`max_remote_write_network_bandwidth_for_server`) and takes minutes. 20 s into the upload the move is cut:

- case `stop_moves`: `SYSTEM STOP MOVES <table>`, a quiet window, then `SYSTEM START MOVES`;
- case `server_stop`: `docker stop` (`SIGTERM`, no client connection open), the limit is lifted while the
  server is down, the server is started again.

Only conditions a user can reach: a storage policy, a TTL rule, `SYSTEM STOP MOVES`, a server stop and a
bandwidth limit. The card needs the policy `pol_move` and a local disk `local1`, which the stand of
`stands/upload_stop` writes into every server's configuration.

Thresholds, both cases: the move task leaves `system.moves` within 10 s of `STOP MOVES` (param
`stop_to_end_max_s`); `docker stop` returns within 15 s (param `stop_to_exit_max_s`) with exit code 0 and
without "Will shutdown forcefully" in the log. Measured on the upload-stop build (tree d07d70e77e5,
acceptance run of 2026-11-29, one 740 MB part, link at 2 MB/s): `STOP MOVES` cut the move after 2.6 s (local
staging) and 0.27 s (S3 staging); `docker stop` exited with code 0 after 5.8 s and 2.6 s. A build without
cancellation of the move upload runs the upload to its end.

Other hard verdicts: after the cut the part is still on the local volume and nothing new is uploaded during a
quiet window of `quiet_s` seconds (less than 4 MiB through the write throttler: lease renewals only); no
`moving/` directory is left; after `START MOVES` (or the restart) the part reaches the CAS disk; the table
equals the oracle (row count and checksum of the generating query); `CHECK TABLE`; no detached part; the
common end checkpoint (fsck, forced GC to `unreachable = 0`).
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
    """Incompressible 1 KiB rows and an old timestamp, so the TTL rule applies to the part at once."""
    return (f"SELECT number AS k, "
            f"arrayStringConcat(arrayMap(i -> reinterpretAsString(sipHash128(number, {seed}, i)), range(32))) AS a, "
            f"arrayStringConcat(arrayMap(i -> reinterpretAsString(sipHash128(number, {seed}, 100 + i)), range(32))) AS b, "
            f"toDateTime('2020-01-01 00:00:00') AS t FROM numbers({rows})")


def _checksum(node, source):
    out = node.query(f"SELECT count(), sum(cityHash64(k, a, b)) FROM {source}").strip()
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


def _docker(*argv, timeout_s=400):
    return subprocess.run(["docker", *argv], capture_output=True, text=True, timeout=timeout_s)


def _throttled(node):
    return int(node.scalar("SELECT value FROM system.events WHERE event = 'RemoteWriteThrottlerBytes'") or 0)


def _moves_running(node, table):
    return int(node.scalar(f"SELECT count() FROM system.moves WHERE database = currentDatabase() "
                           f"AND table = '{table}'")) > 0


def _part_disks(node, table):
    out = node.query(f"SELECT groupArray(disk_name) FROM system.parts WHERE database = currentDatabase() "
                     f"AND table = '{table}' AND active").strip()
    return re.findall(r"[\w]+", out)


def _moving_dirs(container):
    p = _docker("exec", container, "sh", "-c", "find /var/lib/clickhouse -type d -name 'moving' | wc -l",
                timeout_s=120)
    return int((p.stdout or "0").strip() or 0)


@register
class S57StopMovesMidUpload(Scenario):
    name = "S57"
    title = "background move onto the CAS volume cut by STOP MOVES and by a server stop"
    priority = "P1"

    param_table = {
        "dev": {"body_mb": 480, "limit_bps": 4000000, "into_upload_s": 20, "quiet_s": 30,
                "stop_to_end_max_s": 10, "stop_to_exit_max_s": 15, "stop_grace_s": 300,
                "finish_timeout_s": 900, "seed": 5700},
    }

    def _case(self, ctx, result, kind):
        p = ctx.params
        node = ctx.cluster.node1
        table = f"s57_{'a' if kind == 'stop_moves' else 'b'}"
        label = kind
        rows = int(p["body_mb"]) * 1024
        gen = _gen(int(p["seed"]) + (0 if kind == "stop_moves" else 1), rows)
        node.command(
            f"CREATE TABLE {table} (k UInt64, a String CODEC(NONE), b String CODEC(NONE), t DateTime) "
            f"ENGINE = MergeTree ORDER BY k TTL t + INTERVAL 1 DAY TO DISK 'ca' "
            f"SETTINGS storage_policy = 'pol_move', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0")
        node.command(f"SYSTEM STOP MOVES {table}")
        expected = _checksum(node, f"({gen})")
        node.command(f"INSERT INTO {table} {gen}", timeout=900, settings=dict(_INSERT_SETTINGS))
        disks = _part_disks(node, table)
        if disks != ["local1"]:
            result.add(Verdict.inconclusive(f"{label}: the part starts on the local volume", "['local1']", str(disks)))
            return

        # (1) Start the move under the limit and wait until its body is going out.
        limit = int(p["limit_bps"])
        _set_server_limit(node, limit)
        base = _throttled(node)
        node.command(f"SYSTEM START MOVES {table}")
        t_wait = time.monotonic()
        t_up = None
        while time.monotonic() - t_wait < 300:
            if _throttled(node) - base >= _BURST_BYTES and _moves_running(node, table):
                t_up = time.monotonic()
                break
            time.sleep(0.5)
        if t_up is None:
            result.add(Verdict.inconclusive(f"{label}: the move's upload started",
                                            "throttled bytes >= 4 MiB while the move runs", "no upload in 300 s"))
            _set_server_limit(node, 0)
            return
        time.sleep(float(p["into_upload_s"]))
        if not _moves_running(node, table):
            result.add(Verdict.inconclusive(f"{label}: the move was still uploading when the cut was due",
                                            "move running", "it ended first"))
            _set_server_limit(node, 0)
            return
        sent = _throttled(node) - base

        # (2) The cut.
        if kind == "stop_moves":
            ended_s = self._stop_moves(node, table, p, result, label, sent)
        else:
            if not self._server_stop(ctx, node, table, p, result, label, sent):
                return

        # (3) After the cut: still on the local volume (stop case), then the move completes.
        if kind == "stop_moves":
            result.add(Verdict.check(f"{label}: the part stays on the local volume", "['local1']",
                                     str(_part_disks(node, table)), _part_disks(node, table) == ["local1"]))
            result.add(Verdict.check(f"{label}: no moving/ directory is left", "0", str(_moving_dirs(node.container)),
                                     _moving_dirs(node.container) == 0))
            _set_server_limit(node, 0)
            node.command(f"SYSTEM START MOVES {table}")
        deadline = time.monotonic() + float(p["finish_timeout_s"])
        done = False
        while time.monotonic() < deadline:
            try:
                if _part_disks(node, table) == ["ca"]:
                    done = True
                    break
            except QueryError:
                pass
            time.sleep(2)
        result.add(Verdict.check(f"{label}: the part reaches the CAS disk after the move is started again",
                                 "disk ca within the timeout", str(_part_disks(node, table)), done))
        got = _checksum(node, table)
        result.add(Verdict.check(f"{label}: the table equals the oracle", str(expected), str(got), got == expected))
        detached = int(node.scalar(f"SELECT count() FROM system.detached_parts WHERE database = currentDatabase() "
                                   f"AND table = '{table}'"))
        result.add(Verdict.check(f"{label}: no detached part", "0", str(detached), detached == 0))
        check = node.query(f"CHECK TABLE {table}", settings={"check_query_single_value_result": 1}).strip()
        result.add(Verdict.check(f"{label}: CHECK TABLE", "1", check, check == "1"))

    def _stop_moves(self, node, table, p, result, label, sent):
        t0 = time.monotonic()
        node.command(f"SYSTEM STOP MOVES {table}")
        returned_s = time.monotonic() - t0
        ended_s = None
        while time.monotonic() - t0 < 120:
            if not _moves_running(node, table):
                ended_s = time.monotonic() - t0
                break
            time.sleep(0.25)
        # The quiet window starts when the task is gone; bytes already in socket buffers are not counted
        # by the throttler, so only a new upload shows up here.
        after_end = _throttled(node)
        time.sleep(float(p["quiet_s"]))
        quiet_bytes = _throttled(node) - after_end
        limit_s = float(p["stop_to_end_max_s"])
        result.observations[f"{label}_measured"] = {
            "binary": os.environ.get("SCN_BINARY"), "throttled_bytes_at_stop": sent,
            "stop_returned_s": round(returned_s, 3), "stop_to_move_end_s": None if ended_s is None else round(ended_s, 1),
            "quiet_window_throttled_bytes": quiet_bytes}
        result.add(Verdict.reported(
            f"{label}: seconds from STOP MOVES to the end of the move", "see the threshold check below",
            "n/a" if ended_s is None else f"{ended_s:.1f} s",
            f"STOP returned in {returned_s * 1000:.0f} ms; {sent} bytes through the throttler at the stop; "
            f"{quiet_bytes} bytes in the {p['quiet_s']} s after the move ended"))
        result.add(Verdict.check(f"{label}: the move task ends within {limit_s:g} s of STOP MOVES", f"<= {limit_s:g} s",
                                 "n/a" if ended_s is None else f"{ended_s:.1f} s",
                                 ended_s is not None and ended_s <= limit_s))
        result.add(Verdict.check(f"{label}: nothing new is uploaded while moves are stopped",
                                 f"< {_BURST_BYTES} bytes in {p['quiet_s']} s", str(quiet_bytes),
                                 quiet_bytes < _BURST_BYTES))
        return ended_s

    def _server_stop(self, ctx, node, table, p, result, label, sent):
        offset = int(_docker("exec", node.container, "sh", "-c", f"wc -l < {_LOG}").stdout.strip() or 0)
        t0 = time.monotonic()
        _docker("stop", "-t", str(int(p["stop_grace_s"])), node.container, timeout_s=int(p["stop_grace_s"]) + 120)
        exit_s = time.monotonic() - t0
        exit_code = _docker("inspect", "-f", "{{.State.ExitCode}}", node.container).stdout.strip()
        _write_limit_into_stopped_container(node.container, 0)
        t1 = time.monotonic()
        _docker("start", node.container)
        answered = None
        while time.monotonic() - t1 < 240:
            try:
                node.scalar("SELECT 1")
                answered = time.monotonic() - t1
                break
            except Exception:
                time.sleep(0.5)
        lines = []
        if answered is not None:
            lines = _docker("exec", node.container, "sh", "-c", f"tail -n +{offset + 1} {_LOG}",
                            timeout_s=120).stdout.splitlines()
        forced_log = any("Will shutdown forcefully" in l for l in lines)
        limit_s = float(p["stop_to_exit_max_s"])
        result.observations[f"{label}_measured"] = {
            "binary": os.environ.get("SCN_BINARY"), "throttled_bytes_at_stop": sent,
            "stop_to_exit_s": round(exit_s, 1), "exit_code": exit_code, "forced_line": forced_log,
            "start_to_answer_s": None if answered is None else round(answered, 1)}
        result.add(Verdict.reported(
            f"{label}: SIGTERM to exit, exit code, start to first answer", "see the threshold checks below",
            f"{exit_s:.1f} s, exit code {exit_code}, "
            f"{'no answer in 240 s' if answered is None else f'{answered:.1f} s'}",
            f"{sent} bytes through the throttler at the stop; 'Will shutdown forcefully' in the log: {forced_log}"))
        result.add(Verdict.check(f"{label}: SIGTERM to exit within {limit_s:g} s", f"<= {limit_s:g} s",
                                 f"{exit_s:.1f} s", exit_s <= limit_s))
        result.add(Verdict.check(f"{label}: orderly exit", "exit code 0 and no 'Will shutdown forcefully' in the log",
                                 f"exit code {exit_code}, forced line: {forced_log}",
                                 exit_code == "0" and not forced_log))
        result.add(Verdict.check(f"{label}: the server answers after the start", "an answer within 240 s",
                                 "none" if answered is None else f"{answered:.1f} s", answered is not None))
        return answered is not None

    def run(self, ctx, result):
        result.observations["binary"] = os.environ.get("SCN_BINARY")
        self._case(ctx, result, "stop_moves")
        self._case(ctx, result, "server_stop")
        _common.standard_end(ctx, result, [], table_filter="table LIKE 's57_%'", optimize=False)
