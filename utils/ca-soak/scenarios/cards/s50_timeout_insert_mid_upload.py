"""S50: `max_execution_time` on an `INSERT` whose part body is still going out.

Same load as S50 (a part body of fresh incompressible content paced by `max_remote_write_network_bandwidth`),
but nothing kills the query: `max_execution_time` with `timeout_overflow_mode = 'throw'` is set so that at
the deadline the body still needs more than `remaining_min_s` seconds at the limit. The upload must stop at
the deadline, leave no active part, and leave a pool that a repeat of the same `INSERT` (no limit) completes on.

Hard verdicts: the deadline was reached with the upload going out and more than `remaining_min_s` of upload
left (else the run is inconclusive); the query ends within `end_bound_s` of the deadline with
`TIMEOUT_EXCEEDED`; no active part and no row after it; fsck `dangling = 0` right after; the repeat succeeds
and the table equals the oracle; `CHECK TABLE`; the common end checkpoint. Recorded: seconds from the deadline
to the end, blobs the repeat reused. Run once per staging backend (`stands/upload_stop/scn.py S50 --staging local|s3`).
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

_TABLE = "s50_t"
_TIMEOUT_EXCEEDED = 159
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


def _configured_staging(container):
    p = subprocess.run(["docker", "exec", container, "grep", "-c", "<cas_staging_backend>s3<",
                        "/etc/clickhouse-server/config.d/storage_conf.xml"],
                       capture_output=True, text=True, timeout=30)
    return "s3" if p.stdout.strip() not in ("", "0") else "local"


@register
class S50TimeoutInsertMidUpload(Scenario):
    name = "S50"
    title = "max_execution_time on an INSERT whose part is still uploading"
    priority = "P0"

    param_table = {
        "dev": {"body_mb": 480, "limit_bps": 4000000, "deadline_s": 50, "remaining_min_s": 30,
                "end_bound_s": 20, "seed": 5000},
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

        # (1) The paced INSERT with a deadline; nothing else stops it.
        limit = int(p["limit_bps"])
        ins = _Insert(node, ins_sql, "s50_paced",
                      dict(_INSERT_SETTINGS, max_remote_write_network_bandwidth=limit,
                           max_execution_time=int(p["deadline_s"]), timeout_overflow_mode="throw"), 900)
        ins.start()
        ins.join(int(p["deadline_s"]) + 240)
        ended = ins.t_end is not None
        end_after_deadline = (ins.t_end - ins.t_start - int(p["deadline_s"])) if ended else None
        node.command("SYSTEM FLUSH LOGS")
        sent = node.query("SELECT ProfileEvents['QueryRemoteWriteThrottlerBytes'] FROM system.query_log "
                          "WHERE query_id = 's50_paced' AND type != 'QueryStart'").strip()
        sent = int(sent) if sent else None
        left_s = None if sent is None else (body_bytes - sent) / limit
        result.observations["throttled_bytes_at_end"] = sent
        result.observations["upload_left_at_deadline_s"] = None if left_s is None else round(left_s, 1)
        result.observations["deadline_to_insert_end_s"] = (
            None if end_after_deadline is None else round(end_after_deadline, 2))
        result.observations["insert_error"] = ins.error
        if sent is None or sent < _BURST_BYTES or left_s <= float(p["remaining_min_s"]):
            result.add(Verdict.inconclusive(
                "the deadline hit an upload that was going out with enough left",
                f"throttled bytes >= {_BURST_BYTES} and more than {p['remaining_min_s']} s of upload left",
                f"throttled {sent} of {body_bytes} bytes, {left_s} s left; error {ins.error}"))
            return
        result.add(Verdict.check(
            "the deadline hit an upload that was going out with enough left",
            f"throttled bytes >= {_BURST_BYTES} and more than {p['remaining_min_s']} s of upload left",
            f"throttled {sent} of {body_bytes} bytes, {left_s:.0f} s left", True))
        result.add(Verdict.check(
            "the INSERT ends within the bound after its deadline", f"<= {p['end_bound_s']} s",
            "still running" if not ended else f"{end_after_deadline:.1f} s",
            ended and end_after_deadline <= float(p["end_bound_s"])))
        code = ins.error["code"] if ins.error else None
        result.add(Verdict.check("the INSERT ends with TIMEOUT_EXCEEDED", str(_TIMEOUT_EXCEEDED), str(code),
                                 code == _TIMEOUT_EXCEEDED,
                                 (ins.error or {}).get("message", "the INSERT succeeded")[:300]))

        active = int(node.scalar(f"SELECT count() FROM system.parts WHERE database = currentDatabase() "
                                 f"AND table = '{_TABLE}' AND active"))
        rows_now = int(node.scalar(f"SELECT count() FROM {_TABLE}"))
        result.add(Verdict.check("no active part and no row after the deadline", "0 / 0", f"{active} / {rows_now}",
                                 active == 0 and rows_now == 0))
        mid = lifecycle.fsck_summary()
        result.observations["fsck_after_deadline"] = {k: mid.get(k) for k in ("reachable", "dangling", "unreachable")}
        result.add(Verdict.check("fsck dangling = 0 right after the deadline", "0", str(mid.get("dangling")),
                                 mid.get("dangling") == 0))

        # (2) The same INSERT again, no limit.
        t0 = time.monotonic()
        rep = _Insert(node, ins_sql, "s50_repeat", dict(_INSERT_SETTINGS), 900)
        rep.start()
        rep.join(900)
        rep_s = (rep.t_end - t0) if rep.t_end else None
        result.add(Verdict.check("the repeated INSERT succeeds", "no error", str(rep.error), rep.error is None and
                                 rep.t_end is not None))
        result.observations["repeat_insert_s"] = None if rep_s is None else round(rep_s, 1)
        node.command("SYSTEM FLUSH LOGS")
        pe = node.query("SELECT toJSONString(mapFilter((k, v) -> k LIKE 'CASBlob%', ProfileEvents)) "
                        "FROM system.query_log WHERE query_id = 's50_repeat' AND type = 'QueryFinish'").strip()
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
        _common.standard_end(ctx, result, [], table_filter="table LIKE 's50_%'", optimize=False)
