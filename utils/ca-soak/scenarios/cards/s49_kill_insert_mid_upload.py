"""S49: `KILL QUERY` on an `INSERT` whose part body is still going out.

A part body of fresh incompressible content is uploaded under the query's own write bandwidth limit
(`max_remote_write_network_bandwidth`), so the upload needs minutes. Once the query's throttler has passed
the burst and is below half of the body, the query is killed with `KILL QUERY ... SYNC`. The upload must
stop, leave no active part, and leave a pool that a repeat of the same `INSERT` (no limit) completes on.

The staging backend of the disk (`local` or `s3`) is a property of the stand, not of the card: run the card
once per backend (`stands/upload_stop/scn.py S49 --staging local|s3`); the card reads it from `SCN_STAGING` and checks it
against the server configuration.

Hard verdicts: the query ends within `kill_bound_s` of the kill with `QUERY_WAS_CANCELLED`; no active part
and no row after it; fsck `dangling = 0` right after the kill; the repeat succeeds and the table equals the
oracle (row count and checksum of the generating query); `CHECK TABLE`; the common end checkpoint (fsck,
forced GC to `unreachable = 0`). Recorded: seconds from the kill to the end, blobs the repeat reused.
"""

import json
import os
import re
import subprocess
import threading
import time

from soak.cluster import QueryError

from ..framework import lifecycle
from ..framework.base import Scenario, register
from ..framework.report import Verdict
from . import _common

_TABLE = "s49_t"
_QUERY_WAS_CANCELLED = 394
_INSERT_SETTINGS = {
    "max_threads": 1, "max_insert_threads": 1, "min_insert_block_size_rows": 2000000,
    "min_insert_block_size_bytes": 4000000000, "max_insert_block_size": 2000000, "max_block_size": 65536,
}
_BURST_BYTES = 4 * 1024 * 1024


def _gen(seed, rows):
    """Deterministic, incompressible rows of 1 KiB: two 512 B columns of hash output."""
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
    """One statement on its own HTTP request; records when it ended and how."""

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


def _throttled_bytes(node, query_id):
    """The query's `QueryRemoteWriteThrottlerBytes`; None when the query is not running."""
    v = node.query(f"SELECT ProfileEvents['QueryRemoteWriteThrottlerBytes'] FROM system.processes "
                   f"WHERE query_id = '{query_id}'").strip()
    return int(v) if v else None


def _wait_going_out(node, ins, body_bytes, timeout_s):
    """Poll until the upload is going out: past the burst and below half of the body. Returns the
    throttled bytes at that moment, or None when the query ended first or the poll timed out."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline and ins.is_alive():
        v = _throttled_bytes(node, ins.query_id)
        if v is not None and _BURST_BYTES <= v < body_bytes // 2:
            return v
        time.sleep(1.0)
    return None


def _configured_staging(container):
    p = subprocess.run(["docker", "exec", container, "grep", "-c", "<cas_staging_backend>s3<",
                        "/etc/clickhouse-server/config.d/storage_conf.xml"],
                       capture_output=True, text=True, timeout=30)
    return "s3" if p.stdout.strip() not in ("", "0") else "local"


@register
class S49KillInsertMidUpload(Scenario):
    name = "S49"
    title = "KILL QUERY on an INSERT whose part is still uploading"
    priority = "P0"

    param_table = {
        "dev": {"body_mb": 480, "limit_bps": 4000000, "going_out_timeout_s": 240, "settle_s": 15,
                "kill_bound_s": 20, "seed": 4900},
    }

    def run(self, ctx, result):
        p = ctx.params
        node = ctx.cluster.node1
        rows = int(p["body_mb"]) * 1024
        body_bytes = rows * 1024
        gen = _gen(int(p["seed"]), rows)
        ins_sql = f"INSERT INTO {_TABLE} {gen}"

        staging = _configured_staging(node.container)
        result.observations["staging_backend"] = staging
        expected_staging = os.environ.get("SCN_STAGING")
        result.add(Verdict.check("stand staging backend is the one requested", expected_staging or "(unset)",
                                 staging, expected_staging in (None, staging)))

        node.command(
            f"CREATE TABLE {_TABLE} (k UInt64, a String CODEC(NONE), b String CODEC(NONE)) ENGINE = MergeTree "
            f"ORDER BY k SETTINGS storage_policy = 'ca', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0")
        oracle = _checksum(node, f"({gen})")
        result.observations["oracle"] = {"rows": oracle[0], "checksum": oracle[1], "body_bytes": body_bytes}

        # (1) The paced INSERT, killed while the body is going out.
        ins = _Insert(node, ins_sql, "s49_paced",
                      dict(_INSERT_SETTINGS, max_remote_write_network_bandwidth=int(p["limit_bps"])), 900)
        ins.start()
        sent = _wait_going_out(node, ins, body_bytes, float(p["going_out_timeout_s"]))
        if sent is None:
            ins.join(5)
            result.add(Verdict.inconclusive(
                "the upload was going out when the kill was due",
                f"{_BURST_BYTES} <= throttled bytes < {body_bytes // 2}",
                f"the INSERT ended or the wait timed out first: {ins.error}"))
            node.command(f"KILL QUERY WHERE query_id = 's49_paced' SYNC")
            return
        time.sleep(float(p["settle_s"]))
        sent_later = _throttled_bytes(node, "s49_paced")
        if sent_later is None or not sent_later < body_bytes // 2:
            result.add(Verdict.inconclusive(
                "the upload was still going out after the settle pause", f"throttled bytes < {body_bytes // 2}",
                f"{sent_later}: the INSERT ended first or is past half: {ins.error}"))
            return
        sent = sent_later
        t_kill = time.monotonic()
        node.query("KILL QUERY WHERE query_id = 's49_paced' SYNC")
        t_kill_returned = time.monotonic()
        ins.join(180)
        ended = ins.t_end is not None
        end_after_kill = (ins.t_end - t_kill) if ended else None
        result.observations["throttled_bytes_at_kill"] = sent
        result.observations["kill_to_insert_end_s"] = None if end_after_kill is None else round(end_after_kill, 2)
        result.observations["kill_sync_returned_s"] = round(t_kill_returned - t_kill, 2)
        result.observations["insert_error"] = ins.error
        result.add(Verdict.check(
            "the INSERT is gone within the bound after the kill", f"<= {p['kill_bound_s']} s",
            "still running after 180 s" if not ended else f"{end_after_kill:.1f} s", ended and
            end_after_kill <= float(p["kill_bound_s"]),
            f"uploaded {sent} of {body_bytes} bytes when killed"))
        code = ins.error["code"] if ins.error else None
        result.add(Verdict.check("the INSERT ends with QUERY_WAS_CANCELLED", str(_QUERY_WAS_CANCELLED),
                                 str(code), code == _QUERY_WAS_CANCELLED,
                                 (ins.error or {}).get("message", "the INSERT succeeded")[:300]))

        active = int(node.scalar(f"SELECT count() FROM system.parts WHERE database = currentDatabase() "
                                 f"AND table = '{_TABLE}' AND active"))
        rows_now = int(node.scalar(f"SELECT count() FROM {_TABLE}"))
        result.add(Verdict.check("no active part and no row after the kill", "0 / 0", f"{active} / {rows_now}",
                                 active == 0 and rows_now == 0))
        mid = lifecycle.fsck_summary()
        result.observations["fsck_after_kill"] = {k: mid.get(k) for k in ("reachable", "dangling", "unreachable")}
        result.add(Verdict.check("fsck dangling = 0 right after the kill", "0", str(mid.get("dangling")),
                                 mid.get("dangling") == 0))

        # (2) The same INSERT again, no limit.
        t0 = time.monotonic()
        rep = _Insert(node, ins_sql, "s49_repeat", dict(_INSERT_SETTINGS), 900)
        rep.start()
        rep.join(900)
        rep_s = (rep.t_end - t0) if rep.t_end else None
        result.add(Verdict.check("the repeated INSERT succeeds", "no error", str(rep.error), rep.error is None and
                                 rep.t_end is not None))
        result.observations["repeat_insert_s"] = None if rep_s is None else round(rep_s, 1)
        node.command("SYSTEM FLUSH LOGS")
        pe = node.query("SELECT toJSONString(mapFilter((k, v) -> k LIKE 'CASBlob%', ProfileEvents)) "
                        "FROM system.query_log WHERE query_id = 's49_repeat' AND type = 'QueryFinish'").strip()
        result.observations["repeat_cas_blob_events"] = pe
        events = json.loads(pe) if pe else {}
        reused = events.get("CASBlobBodyPutAvoided", 0)
        result.observations["repeat_blobs_reused"] = reused
        result.add(Verdict.reported(
            "blobs the repeat reused (CASBlobBodyPutAvoided)", "recorded", str(reused),
            f"events of the repeat: {pe}; CASBlobReuseIntentPresent counts bodies that were found under a "
            f"deletion intent and sent again"))

        got = _checksum(node, _TABLE)
        result.add(Verdict.check("the table equals the oracle after the repeat", str(oracle), str(got), got == oracle))
        check = node.query(f"CHECK TABLE {_TABLE}", settings={"check_query_single_value_result": 1}).strip()
        result.add(Verdict.check("CHECK TABLE", "1", check, check == "1"))

        # (3) Pool end checkpoint: fsck dangling = 0, forced GC to unreachable = 0, event audit.
        _common.standard_end(ctx, result, [], table_filter="table LIKE 's49_%'", optimize=False)
