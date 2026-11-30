"""S55: `KILL MUTATION` while the mutated part's body is still going out.

`ALTER TABLE ... UPDATE b = reverse(b) WHERE 1` rewrites the one large column of a part. The upload of the
rewritten column is paced by the server-wide write limit. 20 s into that upload the mutation is killed.

Thresholds: the mutation task ends within 10 s of `KILL MUTATION` (param `kill_to_end_max_s`) and the mutated
part does not commit. Measured on the upload-stop build (tree d07d70e77e5, acceptance run of 2026-11-29):
2.0 to 4.7 s, original data kept, `MergeTree` and `ReplicatedMergeTree`, local and S3 staging. A build without
upload cancellation lets the upload finish and commit (63.9 s here) and fails both checks.
The data must match the part log on every build:

Hard verdicts on every build: the mutation's row is gone from `system.mutations` or is done; the table
equals the oracle that `system.part_log` selects (the mutated data if a `MutatePart` row without error exists,
the original data otherwise); one active part and no detached part; `CHECK TABLE`; the common end checkpoint.
Recorded: seconds from the kill to the end of the mutation task (its row leaving `system.merges`), whether
the mutation committed.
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

_TABLE = "s55_t"
_INSERT_SETTINGS = {
    "max_threads": 1, "max_insert_threads": 1, "min_insert_block_size_rows": 2000000,
    "min_insert_block_size_bytes": 4000000000, "max_insert_block_size": 2000000, "max_block_size": 65536,
}
_BURST_BYTES = 4 * 1024 * 1024


def _gen(seed, rows):
    """A small column and one large one (960 B per row of hash output)."""
    return (f"SELECT number AS k, reinterpretAsString(sipHash128(number, {seed}, 0)) AS a, "
            f"arrayStringConcat(arrayMap(i -> reinterpretAsString(sipHash128(number, {seed}, 1 + i)), range(60))) AS b "
            f"FROM numbers({rows})")


def _checksum(node, source, b_expr="b"):
    out = node.query(f"SELECT count(), sum(cityHash64(k, a, {b_expr})) FROM {source}").strip()
    count, total = out.split("\t")
    return int(count), int(total)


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


def _throttled(node):
    return int(node.scalar("SELECT value FROM system.events WHERE event = 'RemoteWriteThrottlerBytes'") or 0)


def _mutation_task_running(node):
    return int(node.scalar(f"SELECT count() FROM system.merges WHERE database = currentDatabase() "
                           f"AND table = '{_TABLE}' AND is_mutation")) > 0


@register
class S55KillMutationMidUpload(Scenario):
    name = "S55"
    title = "KILL MUTATION while the mutated part is still uploading"
    priority = "P1"

    param_table = {
        "dev": {"rows_k": 440, "limit_bps": 5000000, "into_upload_s": 20, "finish_timeout_s": 600, "kill_to_end_max_s": 10,
                "seed": 5500},
    }

    def run(self, ctx, result):
        p = ctx.params
        node = ctx.cluster.node1
        result.observations["binary"] = os.environ.get("SCN_BINARY")
        rows = int(p["rows_k"]) * 1000
        gen = _gen(int(p["seed"]), rows)
        node.command(
            f"CREATE TABLE {_TABLE} (k UInt64, a String CODEC(NONE), b String CODEC(NONE)) ENGINE = MergeTree "
            f"ORDER BY k SETTINGS storage_policy = 'ca', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0")
        orig = _checksum(node, f"({gen})")
        mutated = _checksum(node, f"({gen})", "reverse(b)")
        node.command(f"INSERT INTO {_TABLE} {gen}", timeout=900, settings=dict(_INSERT_SETTINGS))
        got0 = _checksum(node, _TABLE)
        if got0 != orig:
            result.add(Verdict.check("the table equals the oracle before the mutation", str(orig), str(got0), False))
            return
        limit = int(p["limit_bps"])
        _set_server_limit(node, limit)

        # (1) The mutation, killed 20 s into the upload of its output.
        t_before = node.scalar("SELECT toString(now64(6))")
        base_bytes = _throttled(node)
        node.command(f"ALTER TABLE {_TABLE} UPDATE b = reverse(b) WHERE 1", settings={"mutations_sync": 0})
        mutation_id = node.scalar(f"SELECT mutation_id FROM system.mutations WHERE database = currentDatabase() "
                                  f"AND table = '{_TABLE}' AND NOT is_done")
        t_wait = time.monotonic()
        t_up = None
        while time.monotonic() - t_wait < 300:
            if _throttled(node) - base_bytes >= _BURST_BYTES and _mutation_task_running(node):
                t_up = time.monotonic()
                break
            time.sleep(0.5)
        if t_up is None:
            result.add(Verdict.inconclusive("the mutated part's upload started", "throttled bytes >= 4 MiB while "
                                            "the mutation runs", "no upload in 300 s"))
            _set_server_limit(node, 0)
            return
        time.sleep(float(p["into_upload_s"]))
        if not _mutation_task_running(node):
            result.add(Verdict.inconclusive("the mutation was still uploading when the kill was due",
                                            "mutation task running", "it ended first"))
            _set_server_limit(node, 0)
            return
        sent_at_kill = _throttled(node) - base_bytes
        t_kill = time.monotonic()
        node.command(f"KILL MUTATION WHERE database = currentDatabase() AND table = '{_TABLE}' "
                     f"AND mutation_id = '{mutation_id}'")
        kill_returned_s = time.monotonic() - t_kill

        # (2) Until the mutation task is gone.
        ended_s = None
        while time.monotonic() - t_kill < float(p["finish_timeout_s"]):
            if not _mutation_task_running(node):
                ended_s = time.monotonic() - t_kill
                break
            time.sleep(0.5)
        _set_server_limit(node, 0)
        node.command("SYSTEM FLUSH LOGS")
        t_after = node.scalar("SELECT toString(now64(6))")
        committed = int(node.scalar(
            f"SELECT count() FROM system.part_log WHERE database = currentDatabase() AND table = '{_TABLE}' "
            f"AND event_type = 'MutatePart' AND error = 0 "
            f"AND event_time_microseconds >= toDateTime64('{t_before}', 6)")) > 0
        failed_rows = int(node.scalar(
            f"SELECT count() FROM system.part_log WHERE database = currentDatabase() AND table = '{_TABLE}' "
            f"AND event_type = 'MutatePart' AND error != 0 "
            f"AND event_time_microseconds >= toDateTime64('{t_before}', 6)"))
        result.observations["measured"] = {
            "binary": os.environ.get("SCN_BINARY"), "throttled_bytes_at_kill": sent_at_kill,
            "kill_returned_s": round(kill_returned_s, 3),
            "kill_to_task_end_s": None if ended_s is None else round(ended_s, 1),
            "mutation_committed": committed, "mutate_rows_with_error": failed_rows}
        result.add(Verdict.reported(
            "seconds from KILL MUTATION to the end of the mutation task", "see the threshold checks below",
            "n/a (task still running at the timeout)" if ended_s is None else f"{ended_s:.1f} s",
            f"KILL returned in {kill_returned_s * 1000:.0f} ms; {sent_at_kill} bytes sent at the kill; "
            f"mutation committed: {committed}; MutatePart rows with an error: {failed_rows}"))
        result.add(Verdict.check("the mutation task ended", "row left system.merges within the timeout",
                                 "yes" if ended_s is not None else "no", ended_s is not None))
        limit_s = float(p["kill_to_end_max_s"])
        result.add(Verdict.check(f"the mutation task ends within {limit_s:g} s of KILL MUTATION", f"<= {limit_s:g} s",
                                 "n/a" if ended_s is None else f"{ended_s:.1f} s",
                                 ended_s is not None and ended_s <= limit_s))
        result.add(Verdict.check("the killed mutation did not commit its part", "no MutatePart row without error",
                                 "committed" if committed else "not committed", not committed))

        rows_left = node.query(f"SELECT mutation_id, is_done FROM system.mutations WHERE database = currentDatabase() "
                               f"AND table = '{_TABLE}' AND mutation_id = '{mutation_id}'").strip()
        result.add(Verdict.check("the killed mutation is gone from system.mutations or done", "no row, or is_done = 1",
                                 rows_left or "no row", rows_left == "" or rows_left.endswith("\t1")))
        want = mutated if committed else orig
        got = _checksum(node, _TABLE)
        result.add(Verdict.check(
            "the table equals the oracle that part_log selects",
            f"{'mutated' if committed else 'original'} data {want}", str(got), got == want,
            f"MutatePart without error in part_log: {committed}"))
        active = int(node.scalar(f"SELECT count() FROM system.parts WHERE database = currentDatabase() "
                                 f"AND table = '{_TABLE}' AND active"))
        detached = int(node.scalar(f"SELECT count() FROM system.detached_parts WHERE database = currentDatabase() "
                                   f"AND table = '{_TABLE}'"))
        result.add(Verdict.check("one active part and no detached part", "1 / 0", f"{active} / {detached}",
                                 active == 1 and detached == 0))
        check = node.query(f"CHECK TABLE {_TABLE}", settings={"check_query_single_value_result": 1}).strip()
        result.add(Verdict.check("CHECK TABLE", "1", check, check == "1"))
        _common.standard_end(ctx, result, [], table_filter="table LIKE 's55_%'", optimize=False)
