"""S58: a replicated byte fetch onto a CAS disk, cut by `SYSTEM STOP FETCHES` and by a server stop.

A `ReplicatedMergeTree` table has one replica on a plain local disk (server 2) and one on the CAS disk
(server 1). The CAS replica cannot relink the part, so it fetches it by bytes and uploads the body. A 240 MB part
of fresh incompressible content is inserted on the local replica; the fetch on the CAS replica runs over a
slow link (a rate-controlled proxy between server 1 and the object store, `--link` of `stands/upload_stop/scn.py`),
so the upload takes minutes. The server-wide write limit cannot pace this upload: the build does not apply it to
the body upload of a fetched part. 20 s into the upload the fetch is cut:

- case `stop_fetches`: `SYSTEM STOP FETCHES <table>` on the CAS replica, a quiet window, then
  `SYSTEM START FETCHES`;
- case `server_stop`: `docker stop` (`SIGTERM`, no client connection open) of the CAS replica, the limit is
  lifted while it is down, it is started again.

Only conditions a user can reach: a replicated table, `SYSTEM STOP FETCHES`, a server stop and a slow link to
the object store. The card needs the policy `pol_local` and a local disk `local1`, which the stand of `stands/upload_stop`
writes into every server's configuration.

Thresholds, both cases: the fetch leaves `system.replicated_fetches` within 10 s of `STOP FETCHES` (param
`stop_to_end_max_s`); `docker stop` returns within 15 s (param `stop_to_exit_max_s`) with exit code 0 and
without "Will shutdown forcefully" in the log. Measured on the upload-stop build (tree d07d70e77e5,
acceptance run of 2026-11-29, one 740 MB part, link at 2 MB/s): `STOP FETCHES` cut the fetch after 2.9 s
(local staging) and 1.6 s (S3 staging); `docker stop` exited with code 0 after 6.1 s and 4.3 s. A build
without cancellation of the fetch upload runs the upload to its end.

Other hard verdicts: nothing new is uploaded during a quiet window of `quiet_s` seconds that starts `drain_s`
seconds after the cut (less than 4 MiB through the link: lease renewals only; the first seconds carry bytes that
were already in socket buffers); no `tmp-fetch_*` directory is left; after
`START FETCHES` (or the restart) the part arrives on the CAS replica (`SYSTEM SYNC REPLICA`); both replicas equal
the oracle (row count and checksum of the generating query); `CHECK TABLE`; no detached part; the common end
checkpoint (fsck, forced GC to `unreachable = 0`).
"""

import json
import os
import re
import subprocess
import time
import urllib.request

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
    """Incompressible 1 KiB rows: two 512 B columns of hash output."""
    return (f"SELECT number AS k, "
            f"arrayStringConcat(arrayMap(i -> reinterpretAsString(sipHash128(number, {seed}, i)), range(32))) AS a, "
            f"arrayStringConcat(arrayMap(i -> reinterpretAsString(sipHash128(number, {seed}, 100 + i)), range(32))) AS b "
            f"FROM numbers({rows})")


def _checksum(node, source):
    out = node.query(f"SELECT count(), sum(cityHash64(k, a, b)) FROM {source}").strip()
    count, total = out.split("\t")
    return int(count), int(total)


def _link_get(path):
    ctl = os.environ.get("SCN_LINK_CTL")
    if not ctl:
        raise RuntimeError("the stand has no link proxy (run through stands/upload_stop/scn.py with --link)")
    with urllib.request.urlopen(f"http://{ctl}{path}", timeout=10) as r:
        return json.loads(r.read())


def _link_rate(bps):
    _link_get(f"/rate?bps={int(bps)}")


def _link_up():
    return int(_link_get("/stats")["up"])


def _docker(*argv, timeout_s=400):
    return subprocess.run(["docker", *argv], capture_output=True, text=True, timeout=timeout_s)


def _fetch_running(node, table):
    return int(node.scalar(f"SELECT count() FROM system.replicated_fetches WHERE database = currentDatabase() "
                           f"AND table = '{table}'")) > 0


def _tmp_fetch_dirs(container):
    p = _docker("exec", container, "sh", "-c", "find /var/lib/clickhouse -name 'tmp-fetch_*' | wc -l",
                timeout_s=120)
    return int((p.stdout or "0").strip() or 0)


def _active_parts(node, table):
    return int(node.scalar(f"SELECT count() FROM system.parts WHERE database = currentDatabase() "
                           f"AND table = '{table}' AND active"))


@register
class S58StopFetchesMidUpload(Scenario):
    name = "S58"
    title = "replicated byte fetch onto a CAS disk cut by STOP FETCHES and by a server stop"
    priority = "P1"

    param_table = {
        "dev": {"body_mb": 240, "link_bps": 2000000, "into_upload_s": 20, "drain_s": 25, "quiet_s": 30,
                "stop_to_end_max_s": 10, "stop_to_exit_max_s": 15, "stop_grace_s": 300,
                "finish_timeout_s": 900, "seed": 5800},
    }

    def _case(self, ctx, result, kind):
        p = ctx.params
        recv, send = ctx.cluster.node1, ctx.cluster.node2       # recv: CAS replica; send: local-disk replica
        table = f"s58_{'a' if kind == 'stop_fetches' else 'b'}"
        label = kind
        rows = int(p["body_mb"]) * 1024
        gen = _gen(int(p["seed"]) + (0 if kind == "stop_fetches" else 1), rows)
        cols = "(k UInt64, a String CODEC(NONE), b String CODEC(NONE))"
        zk = f"ReplicatedMergeTree('/clickhouse/tables/{table}', '{{replica}}')"
        tail = "ORDER BY k SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, storage_policy"
        recv.command(f"CREATE TABLE {table} {cols} ENGINE = {zk} {tail} = 'ca'")
        send.command(f"CREATE TABLE {table} {cols} ENGINE = {zk} {tail} = 'pol_local'")
        recv.command(f"SYSTEM STOP FETCHES {table}")
        expected = _checksum(send, f"({gen})")
        send.command(f"INSERT INTO {table} {gen}", timeout=900, settings=dict(_INSERT_SETTINGS))

        # (1) Let the CAS replica fetch under the limit and wait until the body is going out.
        if not os.environ.get("SCN_LINK_CTL"):
            result.add(Verdict.inconclusive(f"{label}: the stand has a link proxy", "SCN_LINK_CTL set",
                                            "not set: run through stands/upload_stop/scn.py with --link"))
            return
        _link_rate(int(p["link_bps"]))
        base = _link_up()
        recv.command(f"SYSTEM START FETCHES {table}")
        t_wait = time.monotonic()
        t_up = None
        while time.monotonic() - t_wait < 300:
            if _link_up() - base >= _BURST_BYTES and _fetch_running(recv, table):
                t_up = time.monotonic()
                break
            time.sleep(0.5)
        if t_up is None:
            result.add(Verdict.inconclusive(f"{label}: the fetch's upload started",
                                            "link bytes >= 4 MiB while the fetch runs", "no upload in 300 s"))
            _link_rate(0)
            return
        time.sleep(float(p["into_upload_s"]))
        if not _fetch_running(recv, table):
            result.add(Verdict.inconclusive(f"{label}: the fetch was still uploading when the cut was due",
                                            "fetch running", "it ended first"))
            _link_rate(0)
            return
        sent = _link_up() - base

        # (2) The cut.
        if kind == "stop_fetches":
            self._stop_fetches(recv, table, p, result, label, sent)
            result.add(Verdict.check(f"{label}: no tmp-fetch_* directory is left", "0",
                                     str(_tmp_fetch_dirs(recv.container)), _tmp_fetch_dirs(recv.container) == 0))
            result.add(Verdict.check(f"{label}: the part is not active on the CAS replica yet", "0 active parts",
                                     str(_active_parts(recv, table)), _active_parts(recv, table) == 0))
            _link_rate(0)
            recv.command(f"SYSTEM START FETCHES {table}")
        elif not self._server_stop(recv, p, result, label, sent):
            return

        # (3) The fetch completes.
        recv.command(f"SYSTEM SYNC REPLICA {table}", timeout=int(p["finish_timeout_s"]))
        for n in (recv, send):
            got = _checksum(n, table)
            result.add(Verdict.check(f"{label}: {n.container} equals the oracle", str(expected), str(got),
                                     got == expected))
        detached = int(recv.scalar(f"SELECT count() FROM system.detached_parts WHERE database = currentDatabase() "
                                   f"AND table = '{table}'"))
        result.add(Verdict.check(f"{label}: no detached part on the CAS replica", "0", str(detached), detached == 0))
        check = recv.query(f"CHECK TABLE {table}", settings={"check_query_single_value_result": 1}).strip()
        result.add(Verdict.check(f"{label}: CHECK TABLE on the CAS replica", "1", check, check == "1"))

    def _stop_fetches(self, node, table, p, result, label, sent):
        t0 = time.monotonic()
        node.command(f"SYSTEM STOP FETCHES {table}")
        returned_s = time.monotonic() - t0
        ended_s = None
        while time.monotonic() - t0 < 120:
            if not _fetch_running(node, table):
                ended_s = time.monotonic() - t0
                break
            time.sleep(0.25)
        time.sleep(float(p["drain_s"]))
        before = _link_up()
        time.sleep(float(p["quiet_s"]))
        quiet_bytes = _link_up() - before
        queue = node.query(f"SELECT type, num_tries, postpone_reason FROM system.replication_queue "
                           f"WHERE database = currentDatabase() AND table = '{table}'").strip()
        limit_s = float(p["stop_to_end_max_s"])
        result.observations[f"{label}_measured"] = {
            "binary": os.environ.get("SCN_BINARY"), "link_bytes_at_stop": sent,
            "stop_returned_s": round(returned_s, 3), "stop_to_fetch_end_s": None if ended_s is None else round(ended_s, 1),
            "quiet_window_link_bytes": quiet_bytes, "queue_after_stop": queue[:300]}
        result.add(Verdict.reported(
            f"{label}: seconds from STOP FETCHES to the end of the fetch", "see the threshold check below",
            "n/a" if ended_s is None else f"{ended_s:.1f} s",
            f"STOP returned in {returned_s * 1000:.0f} ms; {sent} bytes through the link at the stop; "
            f"{quiet_bytes} bytes in the {p['quiet_s']} s window {p['drain_s']} s after the fetch ended; queue: {queue[:200]!r}"))
        result.add(Verdict.check(f"{label}: the fetch ends within {limit_s:g} s of STOP FETCHES", f"<= {limit_s:g} s",
                                 "n/a" if ended_s is None else f"{ended_s:.1f} s",
                                 ended_s is not None and ended_s <= limit_s))
        result.add(Verdict.check(f"{label}: nothing new is uploaded while fetches are stopped",
                                 f"< {_BURST_BYTES} bytes in {p['quiet_s']} s", str(quiet_bytes),
                                 quiet_bytes < _BURST_BYTES))

    def _server_stop(self, node, p, result, label, sent):
        offset = int(_docker("exec", node.container, "sh", "-c", f"wc -l < {_LOG}").stdout.strip() or 0)
        t0 = time.monotonic()
        _docker("stop", "-t", str(int(p["stop_grace_s"])), node.container, timeout_s=int(p["stop_grace_s"]) + 120)
        exit_s = time.monotonic() - t0
        exit_code = _docker("inspect", "-f", "{{.State.ExitCode}}", node.container).stdout.strip()
        _link_rate(0)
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
            "binary": os.environ.get("SCN_BINARY"), "link_bytes_at_stop": sent,
            "stop_to_exit_s": round(exit_s, 1), "exit_code": exit_code, "forced_line": forced_log,
            "start_to_answer_s": None if answered is None else round(answered, 1)}
        result.add(Verdict.reported(
            f"{label}: SIGTERM to exit, exit code, start to first answer", "see the threshold checks below",
            f"{exit_s:.1f} s, exit code {exit_code}, "
            f"{'no answer in 240 s' if answered is None else f'{answered:.1f} s'}",
            f"{sent} bytes through the link at the stop; 'Will shutdown forcefully' in the log: {forced_log}"))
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
        self._case(ctx, result, "stop_fetches")
        self._case(ctx, result, "server_stop")
        _common.standard_end(ctx, result, ["s58_a", "s58_b"], table_filter="table LIKE 's58_%'", optimize=False)
