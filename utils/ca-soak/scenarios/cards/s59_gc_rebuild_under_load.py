"""S59: `SYSTEM CAS GC REBUILD FORCE` on the GC leader while two servers write, merge and mutate.

Phase 1. One writer per server inserts into its own replicated table, runs `OPTIMIZE` for merges and one
`ALTER ... DELETE` for a mutation. A third, large table is dropped, and the rebuild is queued on the GC leader
right after. The pool stays in service: the writers go on during the round and none of their statements may fail.
Then the quiesced end checkpoint runs, and the pool must reach the state of a run without the rebuild: fsck `Ok`,
no dangling reference, no stale edge, no unaccounted blob (after bounded GC rounds), the dropped table's blobs
reclaimed, and both tables equal to an oracle computed from `numbers()`.

Phase 2. The same command on the server that does not lead GC is refused, names the lease owner, and queues no
rebuild: no `Rebuild` round starts on either server across committed regular rounds, and the pool is unchanged.

Reclaim check: the dropped table holds at least twice the bytes the live tables reference, so bodies that survive
the drop exceed the 10% slack of `blobs_listed_stored_bytes <= 1.10 * referenced_payload_bytes`. A run where the
live tables outgrew that margin reports the check inconclusive.

Only user-reachable statements: no failpoints, no direct deletion or edit of pool objects.
Time class: the default 15 minute cap; waits are bounded in GC rounds, not seconds.
"""

import threading

from soak import convergence, fsck as fsck_mod, gc_rebuild

from ..framework import lifecycle, sql
from ..framework.base import Scenario, register
from ..framework.report import Verdict
from . import _common

_PREFIX = "s59"
_DISK = "ca"
_COLUMNS = "id UInt64, payload String"
_DELETED_MODULUS = 7
_DELETED_RESIDUE = 3
_STORED_OVER_REFERENCED = 1.10
_DROPPED_OVER_LIVE = 2.0


def _payload_expr(id_expr, payload_bytes):
    return f"concat(toString(cityHash64({id_expr})), repeat('x', {payload_bytes}))"


def _batch(first_id, rows, payload_bytes):
    ids = f"number + {first_id}"
    return f"SELECT {ids} AS id, {_payload_expr(ids, payload_bytes)} AS payload FROM numbers({rows})"


def expected_checksum_query(inserted_rows, deleted_below, payload_bytes):
    """Count and hash of the rows a table must hold: ids `[0, inserted_rows)` minus the ids the mutation removed."""
    return (f"SELECT count(), sum(sipHash64(id, payload)) FROM "
            f"(SELECT number AS id, {_payload_expr('number', payload_bytes)} AS payload FROM numbers({inserted_rows}) "
            f"WHERE NOT (number < {deleted_below} AND number % {_DELETED_MODULUS} = {_DELETED_RESIDUE})) "
            f"FORMAT TabSeparated")


class _Writer(threading.Thread):
    """Inserts batches of known ids into one table, merges every few batches, and deletes once.

    The delete removes ids below the next id to insert, so the table's content stays a function of
    `(batches, delete_cutoff)` only."""

    def __init__(self, node, table, *, rows, payload_bytes, delete_at, merge_every, max_batches, pause_s):
        super().__init__(daemon=True)
        self.node, self.table = node, table
        self.rows, self.payload_bytes = rows, payload_bytes
        self.delete_at, self.merge_every, self.max_batches, self.pause_s = delete_at, merge_every, max_batches, pause_s
        self.batches = 0
        self.delete_cutoff = 0
        self.errors = []
        self.stopping = threading.Event()

    def run(self):
        try:
            while not self.stopping.is_set() and self.batches < self.max_batches:
                sql.insert_values(self.node, self.table, _batch(self.batches * self.rows, self.rows, self.payload_bytes))
                self.batches += 1
                if self.batches % self.merge_every == 0:
                    self.node.command(f"OPTIMIZE TABLE {self.table}", timeout=600)
                if self.batches == self.delete_at:
                    self.delete_cutoff = self.batches * self.rows
                    self.node.command(
                        f"ALTER TABLE {self.table} DELETE WHERE id < {self.delete_cutoff} "
                        f"AND id % {_DELETED_MODULUS} = {_DELETED_RESIDUE}",
                        timeout=900, settings={"mutations_sync": 2})
                self.stopping.wait(self.pause_s)
        except Exception as e:   # noqa: BLE001 -- recorded; a failed statement during the rebuild is a verdict
            self.errors.append(str(e)[:300])

    def finish(self):
        self.stopping.set()
        self.join(900)


_POLL = threading.Event()   # never set: a bounded wait between polls of a condition


def _wait_batches(writers, target, *, max_polls, poll_s=0.5):
    """Poll, at most `max_polls` times, until every writer completed `target` batches or one failed.
    True when every writer completed them."""
    for _ in range(max_polls):
        if all(w.batches >= target for w in writers) or any(w.errors for w in writers):
            break
        _POLL.wait(poll_s)
    return all(w.batches >= target for w in writers)


def _rebuild_count(node, since):
    node.query("SYSTEM FLUSH LOGS", timeout=120)
    return int(node.scalar(
        f"SELECT count() FROM system.cas_gc_log WHERE disk_name = '{_DISK}' AND trigger = 'Rebuild' "
        f"AND event_type = 'RoundStart' AND event_time_microseconds >= toDateTime64('{since}', 6)"))


@register
class S59GcRebuildUnderLoad(Scenario):
    name = "S59"
    title = "GC rebuild under load"
    priority = "P1"

    param_table = {
        "dev": {"rows": 100, "payload_bytes": 1024, "dropped_rows": 100000, "warm_batches": 6, "post_batches": 6,
                "delete_at": 4, "merge_every": 3, "max_batches": 150, "pause_s": 0.2, "rebuild_timeout_s": 600,
                "unaccounted_waits": 3, "wait_polls": 600},
        "ci": {"rows": 200, "payload_bytes": 2048, "dropped_rows": 400000, "warm_batches": 20, "post_batches": 20,
               "delete_at": 12, "merge_every": 4, "max_batches": 200, "pause_s": 0.2, "rebuild_timeout_s": 900,
               "unaccounted_waits": 4, "wait_polls": 1200},
        "full": {"rows": 200, "payload_bytes": 4096, "dropped_rows": 400000, "warm_batches": 60, "post_batches": 60,
                 "delete_at": 30, "merge_every": 5, "max_batches": 300, "pause_s": 0.2, "rebuild_timeout_s": 1800,
                 "unaccounted_waits": 6, "wait_polls": 3600},
    }

    def run(self, ctx, result):
        p = self.resolve_params(ctx.scale, getattr(ctx, "param_overrides", None) or {})
        cl = ctx.cluster
        rows, payload = int(p["rows"]), int(p["payload_bytes"])
        kept = {"a": f"{_PREFIX}_a", "b": f"{_PREFIX}_b"}
        dropped = f"{_PREFIX}_dropped"

        for node in cl.nodes():
            for t in (*kept.values(), dropped):
                sql.create_ca_table(node, t, columns=_COLUMNS, order_by="id")
        sql.insert_random(cl.node1, dropped, rows=int(p["dropped_rows"]), payload_bytes=payload)
        dropped_bytes = int(p["dropped_rows"]) * payload

        writers = [
            _Writer(cl.node1, kept["a"], rows=rows, payload_bytes=payload, delete_at=int(p["delete_at"]),
                    merge_every=int(p["merge_every"]), max_batches=int(p["max_batches"]), pause_s=float(p["pause_s"])),
            _Writer(cl.node2, kept["b"], rows=rows, payload_bytes=payload, delete_at=int(p["delete_at"]),
                    merge_every=int(p["merge_every"]), max_batches=int(p["max_batches"]), pause_s=float(p["pause_s"])),
        ]
        outcome = None
        window = None
        try:
            for w in writers:
                w.start()
            warm = _wait_batches(writers, int(p["warm_batches"]), max_polls=int(p["wait_polls"]))
            if not warm:
                result.add(Verdict.check("writers warmed up before the rebuild", f">= {p['warm_batches']} batches each",
                                         [w.batches for w in writers], False, f"errors: {[w.errors for w in writers]}"))
                return
            sql.drop_table_both(cl, dropped)
            at_request = [w.batches for w in writers]
            outcome = gc_rebuild.rebuild(cl.nodes(), _DISK, force=True, timeout_s=float(p["rebuild_timeout_s"]))
            at_finish = [w.batches for w in writers]
            window = [b - a for a, b in zip(at_request, at_finish)]
            _wait_batches(writers, min(at_finish) + int(p["post_batches"]), max_polls=int(p["wait_polls"]))
        except gc_rebuild.RebuildError as e:
            result.add(Verdict.check("rebuild was queued and its round finished", "a finished Rebuild round",
                                     f"{type(e).__name__}: {e}", False))
            return
        finally:
            for w in writers:
                w.finish()

        self._rebuild_verdicts(result, outcome, window, writers)
        end = _common.standard_end(ctx, result, list(kept.values()))
        self._oracle(result, cl, kept, writers, rows_per_batch=rows, payload=payload, name="after the rebuild and the drain")
        summary = self._pool_verdicts(ctx, result, cl, end, dropped_bytes, int(p["unaccounted_waits"]))
        result.observations["fsck_after_convergence"] = summary
        self._refused_on_follower(ctx, result, cl, kept, writers, rows, payload)

    def _rebuild_verdicts(self, result, outcome, window, writers):
        result.observations["rebuild"] = {
            "leader": outcome.leader_container, "round_attempt_id": outcome.round_attempt_id,
            "status": outcome.status, "reason_code": outcome.reason_code, "counters": outcome.counters}
        result.add(Verdict.check(
            "the rebuild round succeeded", "RoundFinish Ok, committed",
            f"status={outcome.status} reason={outcome.reason_code} committed={outcome.is_committed}",
            outcome.succeeded and outcome.is_committed, outcome.error))
        counters = outcome.counters
        result.add(Verdict.check(
            "the rebuild counted the live tables", "namespaces_read >= 2 and refs_committed > 0",
            counters, counters.get("namespaces_read", 0) >= 2 and counters.get("refs_committed", 0) > 0,
            "the GCStateRebuild row's counters"))
        result.add(Verdict.check(
            "no write failed while the rebuild ran", "0 errors", [w.errors for w in writers],
            not any(w.errors for w in writers), "inserts, OPTIMIZE and ALTER DELETE of both servers"))
        result.add(Verdict.check(
            "inserts completed between the request and the end of the round", "> 0 on each server",
            window, all(n > 0 for n in window),
            "the pool stays in service; a server whose writer did not move may not have been under load"))

    def _oracle(self, result, cl, kept, writers, *, rows_per_batch, payload, name):
        by_table = {kept["a"]: writers[0], kept["b"]: writers[1]}
        for table, writer in by_table.items():
            for node in cl.nodes():
                node.command(f"SYSTEM SYNC REPLICA {table}", timeout=600)
            expected = cl.node1.query(expected_checksum_query(writer.batches * rows_per_batch, writer.delete_cutoff, payload)).strip()
            agree, values = sql.replicas_agree(cl, sql.table_checksum_query(table, cols="id, payload"))
            result.add(Verdict.check(
                f"{table} equals the oracle on both servers ({name})", f"count/hash {expected}", values,
                agree and set(values.values()) == {expected}))

    def _pool_verdicts(self, ctx, result, cl, end, dropped_bytes, waits):
        detail = end.get("fsck_detail") or {}
        if not detail:
            result.add(Verdict.inconclusive("fsck of the drained pool", "status Ok", "the final detailed fsck is unavailable"))
        else:
            result.add(Verdict.check("fsck status after the drain", "Ok", detail.get("status"), detail.get("status") == "Ok",
                                     f"reason_code={detail.get('reason_code')}"))
            result.add(Verdict.check("no dangling reference", "0", detail.get("dangling"), detail.get("dangling") == 0))
            kind, why = fsck_mod.stale_edge_verdict(detail, detail=True)
            result.add(Verdict.check("no stale edge", "clean", kind, kind == "clean", why))

        history = []
        summary = {}
        for attempt in range(waits + 1):
            summary = lifecycle.fsck_summary()
            unaccounted = summary.get("unaccounted")
            history.append(unaccounted)
            if unaccounted == 0 or unaccounted is None or attempt == waits:
                break
            above = convergence.highest_committed_round(cl.nodes()) or 0
            try:
                convergence.wait_for_committed_rounds(cl.nodes(), above_round=above, need=2, timeout_s=600)
            except convergence.RoundWaitTimeout as e:
                result.note_anomaly(f"S59: round wait before attempt {attempt + 1} timed out: {e}")
                summary = lifecycle.fsck_summary()
                history.append(summary.get("unaccounted"))
                break
        result.observations["unaccounted_history"] = history
        result.observations["manifests_unreferenced"] = summary.get("manifests_unreferenced")
        if history[-1] is None:
            result.add(Verdict.inconclusive("no unaccounted blob after the orphan sweep and GC rounds", "0",
                                            "the scan did not measure blobs_unaccounted"))
        else:
            result.add(Verdict.check(
                "no unaccounted blob after the orphan sweep and GC rounds", "0", f"history {history}", history[-1] == 0,
                f"up to {waits} waits of two committed rounds each"))

        stored, referenced = summary.get("blobs_listed_stored_bytes"), summary.get("referenced_payload_bytes")
        name = "the dropped table's blobs were reclaimed"
        expected = f"blobs_listed_stored_bytes <= {_STORED_OVER_REFERENCED} * referenced_payload_bytes"
        if stored is None or referenced is None:
            result.add(Verdict.inconclusive(name, expected, "the scan did not measure both byte counts"))
        elif dropped_bytes < _DROPPED_OVER_LIVE * referenced:
            result.add(Verdict.inconclusive(
                name, expected, f"the live tables reference {referenced} B, over half of the dropped table's {dropped_bytes} B: "
                                "surviving bodies would hide inside the slack"))
        else:
            result.add(Verdict.check(
                name, expected, f"stored {stored} B, referenced {referenced} B, dropped table {dropped_bytes} B",
                stored <= _STORED_OVER_REFERENCED * referenced))
        return summary

    def _refused_on_follower(self, ctx, result, cl, kept, writers, rows, payload):
        leader, gc_id = gc_rebuild.find_leader(cl.nodes(), _DISK)
        follower = next(n for n in cl.nodes() if n is not leader)
        since = leader.scalar("SELECT toString(now64(6))")
        try:
            gc_rebuild.send_rebuild(follower, _DISK, force=True)
        except gc_rebuild.RebuildRefused as refusal:
            result.add(Verdict.check("a rebuild on the non-leader is refused and names the owner",
                                     f"refused, lease held by {gc_id}", f"owner {refusal.owner_gc_id}: {refusal}",
                                     refusal.owner_gc_id == gc_id))
        else:
            result.add(Verdict.check("a rebuild on the non-leader is refused and names the owner", "refused",
                                     "queued", False, "the follower accepted the command"))

        above = convergence.highest_committed_round(cl.nodes()) or 0
        try:
            rounds = convergence.wait_for_committed_rounds(cl.nodes(), above_round=above, need=2, timeout_s=600)
        except convergence.RoundWaitTimeout as e:
            result.add(Verdict.inconclusive("the refused rebuild queued nothing", "no Rebuild round on either server", str(e)))
            return
        started = {n.container: _rebuild_count(n, since) for n in cl.nodes()}
        result.add(Verdict.check(
            "the refused rebuild queued nothing", "no Rebuild round on either server across two committed rounds",
            f"rounds {rounds}, Rebuild rounds started {started}", not any(started.values())))
        summary = lifecycle.fsck_summary()
        result.add(Verdict.check("fsck status after the refusal", "Ok", summary.get("status"), summary.get("status") == "Ok"))
        self._oracle(result, cl, kept, writers, rows_per_batch=rows, payload=payload, name="after the refusal")
