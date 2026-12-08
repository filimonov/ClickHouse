"""`SYSTEM CAS GC REBUILD`: find the GC leader, queue the rebuild, wait for its round, return the outcome.

The command only queues: it answers one `Queued` row and the scheduler runs the rebuild as its next round
(`trigger = 'Rebuild'`). The outcome is that round's `RoundFinish` row in `system.cas_gc_log`; the figures of the
new baseline are the `phase_metrics` of the round's `ReplayOwners` row there. A refusal raises, a
round that does not finish within the bound raises `RebuildTimeout`; nothing here falls back to another path.
Formats: docs `antalya/cas/operations/debugging.md#sql-gc-rebuild`.
"""

import json
import re
import time
from dataclasses import dataclass, field

from soak.cluster import QueryError


class RebuildError(Exception):
    """The command could not be issued or its answer was not the documented one."""


class RebuildRefused(RebuildError):
    """The server refused the command (`CAS GC rebuild refused: ...`). `owner_gc_id` names the GC lease holder
    when the refusal says another server holds it."""

    def __init__(self, message: str, owner_gc_id: str | None = None):
        super().__init__(message)
        self.owner_gc_id = owner_gc_id


class RebuildTimeout(RebuildError):
    """The queued rebuild round did not finish within the bound."""


@dataclass(frozen=True)
class Queued:
    gc_id: str
    is_forced: bool


@dataclass(frozen=True)
class RebuildOutcome:
    """The `RoundFinish` row of the rebuild round, and the `phase_metrics` of its `ReplayOwners` row: empty when the
    round ended before that phase."""
    leader_container: str
    gc_id: str
    round_attempt_id: str
    status: str
    error: str
    is_committed: bool
    counters: dict = field(default_factory=dict)

    @property
    def succeeded(self) -> bool:
        return self.status == "Ok"


_REFUSAL_MARK = "CAS GC rebuild refused:"
_OWNER_RE = re.compile(r"the GC lease is held by (\S+)")


def parse_queued(text: str, disk: str, *, force: bool) -> Queued:
    """The one-row answer of the command, as `TabSeparated`: `disk_name gc_id status is_forced`."""
    fields = text.strip().split("\t")
    if len(fields) != 4:
        raise RebuildError(f"SYSTEM CAS GC REBUILD answered {len(fields)} fields, expected 4: {text!r}")
    got_disk, gc_id, status, is_forced = fields
    if (got_disk, status) != (disk, "Queued") or is_forced != ("1" if force else "0"):
        raise RebuildError(f"SYSTEM CAS GC REBUILD did not answer Queued for {disk!r} (force={force}): {text!r}")
    return Queued(gc_id=gc_id, is_forced=force)


def parse_refusal(error: QueryError) -> RebuildRefused | None:
    """`RebuildRefused` for an exception that carries the refusal text of the command, else None."""
    body = error.body or ""
    at = body.find(_REFUSAL_MARK)
    if at < 0:
        return None
    reason = body[at:].splitlines()[0].strip()
    owner = _OWNER_RE.search(reason)
    return RebuildRefused(reason, owner.group(1) if owner else None)


def send_rebuild(node, disk: str, *, force: bool, timeout_s: float = 120.0) -> Queued:
    """Issue the command on `node`. Raises `RebuildRefused` on a refusal; any other server error propagates."""
    sql = f"SYSTEM CAS GC REBUILD {'FORCE ' if force else ''}{disk}"
    try:
        out = node.query(sql, timeout=timeout_s)
    except QueryError as e:
        refusal = parse_refusal(e)
        if refusal is not None:
            raise refusal from e
        raise
    return parse_queued(out, disk, force=force)


def _gc_row(node, disk: str):
    out = node.query(f"SELECT is_leader, gc_id, leader_gc_id FROM system.cas_gc WHERE disk_name = '{disk}'").strip()
    if not out:
        return None
    is_leader, gc_id, leader_gc_id = out.split("\t")
    return int(is_leader), gc_id, leader_gc_id


def find_leader(nodes, disk: str, *, timeout_s: float = 30.0, poll_s: float = 1.0,
                sleep_fn=time.sleep, now_fn=time.monotonic):
    """`(leader_node, leader_gc_id)` once exactly one node reports `is_leader = 1` and every other node
    names that node's `gc_id` as the lease owner. Raises `RebuildError` when that does not hold in time."""
    deadline = now_fn() + timeout_s
    last = None
    while True:
        rows = []
        for node in nodes:
            try:
                rows.append(_gc_row(node, disk))
            except Exception as e:   # noqa: BLE001 -- a node that cannot answer is not a leader; the bound decides
                rows.append(None)
                last = f"{node.container}: {e}"
        if all(r is not None for r in rows):
            leaders = [i for i, r in enumerate(rows) if r[0] == 1]
            if len(leaders) == 1:
                gc_id = rows[leaders[0]][1]
                if all(r[2] == gc_id for i, r in enumerate(rows) if i != leaders[0]):
                    return nodes[leaders[0]], gc_id
            last = f"system.cas_gc rows (is_leader, gc_id, leader_gc_id): {rows}"
        if now_fn() >= deadline:
            raise RebuildError(f"no single GC leader that every node names within {timeout_s:.0f} s; last: {last}")
        sleep_fn(poll_s)


def _rebuild_round_row(node, disk: str, since: str):
    """`(gc_round_attempt_id, status, error, is_committed)` of the first finished `Rebuild` round on `node` after
    `since`, or None. The round committed when it wrote a GC generation."""
    node.query("SYSTEM FLUSH LOGS", timeout=120)
    out = node.query(
        "SELECT gc_round_attempt_id, status, error, gc_generation "
        "FROM system.cas_gc_log "
        f"WHERE disk_name = '{disk}' AND trigger = 'Rebuild' AND event_type = 'RoundFinish' "
        f"AND event_time_microseconds >= toDateTime64('{since}', 6) "
        "ORDER BY event_time_microseconds LIMIT 1", timeout=120).strip("\n")
    if not out:
        return None
    fields = out.split("\t")
    if len(fields) != 4:
        raise RebuildError(f"the Rebuild round row has {len(fields)} fields, expected 4: {out!r}")
    attempt, status, error, gc_generation = fields
    return attempt, status, error, gc_generation != "\\N"


def _rebuild_counters(node, disk: str, round_attempt_id: str) -> dict:
    out = node.query(
        "SELECT toJSONString(phase_metrics) FROM system.cas_gc_log "
        f"WHERE disk_name = '{disk}' AND event_type = 'PhaseFinish' AND phase = 'ReplayOwners' "
        f"AND gc_round_attempt_id = '{round_attempt_id}' "
        "ORDER BY event_time_microseconds LIMIT 1", timeout=120).strip()
    return json.loads(out) if out else {}


def wait_rebuild_round(node, disk: str, since: str, *, timeout_s: float, poll_s: float = 1.0,
                       sleep_fn=time.sleep, now_fn=time.monotonic) -> RebuildOutcome:
    """Poll `node` until the `Rebuild` round queued after `since` finishes. Raises `RebuildTimeout` after `timeout_s`."""
    deadline = now_fn() + timeout_s
    while True:
        row = _rebuild_round_row(node, disk, since)
        if row is not None:
            attempt, status, error, committed = row
            gc_id = _gc_row(node, disk)[1]
            return RebuildOutcome(leader_container=node.container, gc_id=gc_id, round_attempt_id=attempt, status=status,
                                  error=error, is_committed=committed,
                                  counters=_rebuild_counters(node, disk, attempt))
        if now_fn() >= deadline:
            raise RebuildTimeout(f"no finished Rebuild round on {node.container} within {timeout_s:.0f} s after {since}")
        sleep_fn(poll_s)


def rebuild(nodes, disk: str = "ca", *, force: bool = True, timeout_s: float = 600.0, poll_s: float = 1.0,
            sleep_fn=time.sleep, now_fn=time.monotonic) -> RebuildOutcome:
    """Run `SYSTEM CAS GC REBUILD [FORCE]` on the GC leader of `nodes` and return the outcome of its round.

    The request has no id; the round is the first `Rebuild` round the leader finishes after the request.
    Raises `RebuildRefused`, `RebuildTimeout` or `RebuildError`. A round that finished `Failed` is returned,
    not raised: the caller judges it."""
    leader, _ = find_leader(nodes, disk, sleep_fn=sleep_fn, now_fn=now_fn)
    since = leader.query("SELECT toString(now64(6))", timeout=60).strip()
    send_rebuild(leader, disk, force=force)
    return wait_rebuild_round(leader, disk, since, timeout_s=timeout_s, poll_s=poll_s, sleep_fn=sleep_fn, now_fn=now_fn)
