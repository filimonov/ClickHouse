"""S59: `SYSTEM CAS GC REBUILD FORCE` on the GC leader while servers write, merge, mutate and die mid-insert.

Stand: the `gc_shards8` variant (`cas_gc_shards` 8, `cas_gc_interval_sec` 2), so the rebuild writes the counts
and seals of eight shards. The card fails when the rebuild reports fewer than four.

Phase 1, rebuild under load. One writer per server inserts into its own replicated table, runs `OPTIMIZE` for
merges and one `ALTER ... DELETE` for a mutation. A third, large table is dropped, and the rebuild is queued on
the GC leader right after. The writers go on during the round and none of their statements may fail.

Phase 2, an abandoned build. The follower runs an `INSERT` whose part upload is paced by the query's
`max_remote_write_network_bandwidth`; its manifest is precommitted before the bodies go out, so while the
bodies are going out the build owns a manifest that no committed part names. The follower is then killed with
`SIGKILL`, and a second rebuild runs on the leader while the follower is down and the leader's writer goes on.
The rebuild must count the build as an unfinished part, and fsck must list its manifest and the bodies it had
uploaded. After the follower restarts it drops the build's precommit, and the build's manifest and every body
it uploaded must be gone within `reclaim_rounds` committed GC rounds. Three are needed with this stand: one
folds the removal, deletes the manifest and condemns the bodies; one deletes the bodies; one deletes their
deletion intents.

Then the quiesced end checkpoint, and the pool must reach the state of a run without the rebuilds: both tables
equal to an oracle computed from `numbers()`; the offline `cas-fsck --detail` `Ok` with no dangling reference
and no stale edge; and, after at most `unaccounted_waits` waits of two committed rounds, `SYSTEM CAS FSCK`
`Ok` with nothing referenced missing, no unaccounted blob, and the stored bytes of the listed blob bodies
equal, to the byte, to the stored bytes of the blobs live parts reference. The dropped table and the abandoned
build leave nothing behind only if that equality holds.

Phase 3. The same command on the server that does not lead GC is refused, names the lease owner, and queues no
rebuild: no `Rebuild` round starts on either server across committed regular rounds, and the pool is unchanged.

Only user-reachable conditions: SQL statements and a `SIGKILL` of a server; no failpoints, no direct deletion or
edit of pool objects.
Time class: the default 15 minute cap; waits are bounded in GC rounds, not seconds.
"""

import json
import subprocess
import threading
import time
from dataclasses import dataclass

from soak import convergence, fsck as fsck_mod, gc_rebuild
from soak.cluster import QueryError

from ..framework import cluster_boot, lifecycle, sql
from ..framework.base import Scenario, register
from ..framework.report import Verdict
from . import _common

_PREFIX = "s59"
_DISK = "ca"
_COLUMNS = "id UInt64, payload String"
_DELETED_MODULUS = 7
_DELETED_RESIDUE = 3
_MIN_GC_SHARDS = 4
_ABANDONED = f"{_PREFIX}_abandoned"
_ABANDONED_QUERY_ID = f"{_PREFIX}_abandoned_insert"
_STORED_BYTES_TOLERANCE = 0
_BURST_BYTES = 4 * 1024 * 1024
_PACED_SETTINGS = {
    "max_threads": 1, "max_insert_threads": 1, "min_insert_block_size_rows": 2000000,
    "min_insert_block_size_bytes": 4000000000, "max_insert_block_size": 2000000, "max_block_size": 65536,
}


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


def _incompressible_rows(seed, rows):
    """Rows of 1 KiB, two 512 B columns of hash output, unique to `seed`."""
    return (f"SELECT number AS k, "
            f"arrayStringConcat(arrayMap(i -> reinterpretAsString(sipHash128(number, {seed}, i)), range(32))) AS a, "
            f"arrayStringConcat(arrayMap(i -> reinterpretAsString(sipHash128(number, {seed}, 100 + i)), range(32))) AS b "
            f"FROM numbers({rows})")


def manifest_key(namespace, manifest_id):
    """Pool-relative key of the part manifest that `system.cas_log` names as `namespace` and `epoch:seq:ordinal`."""
    epoch, seq, ordinal = (int(x) for x in manifest_id.split(":"))
    return f"cas/manifests/{namespace}/{epoch:016x}-{seq:016x}/{ordinal:06d}.zst"


def blob_key(blob_hash):
    """Pool-relative key of the blob body that `system.cas_log` names as `<algo>:<hex>`."""
    algo, digest = blob_hash.split(":", 1)
    return f"blobs/{algo}/{digest[:2]}/{digest}"


@dataclass(frozen=True)
class AbandonedBuild:
    """The build of the killed `INSERT`, from its `ManifestWrite` and `BlobWrite` rows."""
    namespace: str
    manifest_id: str
    blob_hashes: tuple
    uploaded_hashes: tuple = ()

    @property
    def manifest_key(self):
        return manifest_key(self.namespace, self.manifest_id)

    def keys(self):
        return {self.manifest_key, *(blob_key(h) for h in self.blob_hashes), *(blob_key(h) for h in self.uploaded_hashes)}


def present_keys(fsck_result, keys):
    """`{key: fsck class}` for every one of `keys` that the `--detail` scan listed. Detail keys carry the pool
    prefix, `keys` do not."""
    found = {}
    for row in fsck_result.get("detail") or []:
        for key in keys:
            if row["key"].endswith("/" + key):
                found[key] = row["class"]
    return found


def leftovers(present):
    """The listed keys no live part names: a body a live part shares is reachable and stays."""
    return sorted(k for k, cls in present.items() if cls != "reachable")


def shards_verdict(result, counters):
    shards = counters.get("gc_shards")
    result.add(Verdict.check(
        "the rebuild ran over several GC shards", f"gc_shards >= {_MIN_GC_SHARDS}", shards,
        shards is not None and shards >= _MIN_GC_SHARDS, "the ReplayOwners phase metrics; the stand sets cas_gc_shards"))


class _Writer(threading.Thread):
    """Inserts batches of known ids into one table, merges every few batches, and deletes once.

    The delete removes ids below the next id to insert, so the table's content stays a function of
    `(batches, delete_cutoff)` only. `pause` returns once no statement is in flight and holds the next
    batch until `resume`."""

    def __init__(self, node, table, *, rows, payload_bytes, delete_at, merge_every, max_batches, pause_s):
        super().__init__(daemon=True)
        self.node, self.table = node, table
        self.rows, self.payload_bytes = rows, payload_bytes
        self.delete_at, self.merge_every, self.max_batches, self.pause_s = delete_at, merge_every, max_batches, pause_s
        self.batches = 0
        self.delete_cutoff = 0
        self.errors = []
        self.stopping = threading.Event()
        self._resumed = threading.Event()
        self._resumed.set()
        self._in_batch = threading.Lock()

    def run(self):
        try:
            while not self.stopping.is_set() and self.batches < self.max_batches:
                self._resumed.wait()
                with self._in_batch:
                    if self.stopping.is_set():
                        break
                    if not self._resumed.is_set():
                        continue
                    self._one_batch()
                self.stopping.wait(self.pause_s)
        except Exception as e:   # noqa: BLE001 -- recorded; a failed statement during the rebuild is a verdict
            self.errors.append(str(e)[:300])

    def _one_batch(self):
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

    def pause(self):
        self._resumed.clear()
        with self._in_batch:
            pass

    def resume(self):
        self._resumed.set()

    def finish(self):
        self.stopping.set()
        self._resumed.set()
        self.join(900)


class _PacedInsert(threading.Thread):
    """One `INSERT` on its own request; records how it ended."""

    def __init__(self, node, statement, settings, timeout_s):
        super().__init__(daemon=True)
        self.node, self.statement, self.settings, self.timeout_s = node, statement, settings, timeout_s
        self.error = None

    def run(self):
        try:
            self.node.command(self.statement, timeout=self.timeout_s, settings=self.settings)
        except Exception as e:   # noqa: BLE001 -- the kill ends this request; the card judges the build, not this
            self.error = f"{type(e).__name__}: {e}"[:300]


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


def _throttled_bytes(node, query_id):
    """The query's `QueryRemoteWriteThrottlerBytes`; None when the query is not running."""
    v = node.query(f"SELECT ProfileEvents['QueryRemoteWriteThrottlerBytes'] FROM system.processes "
                   f"WHERE query_id = '{query_id}'").strip()
    return int(v) if v else None


def _sql_fsck(node):
    row = node.query(f"SYSTEM CAS FSCK {_DISK}", timeout=900, settings={"default_format": "JSONEachRow"})
    return json.loads(row.strip().splitlines()[0])


def _abandoned_build(node, query_id):
    """The build of `query_id` from the node's flushed `system.cas_log`, or None when it wrote no manifest."""
    node.query("SYSTEM FLUSH LOGS", timeout=120)
    row = node.query(
        "SELECT namespace, manifest_id, arrayStringConcat(files.blob_hash, ',') FROM system.cas_log "
        f"WHERE query_id = '{query_id}' AND event_type = 'ManifestWrite' "
        f"AND (SELECT count() FROM system.cas_log WHERE query_id = '{query_id}' AND event_type = 'PrecommitAdd') > 0 "
        "ORDER BY event_time_microseconds LIMIT 1").strip("\n")
    if not row:
        return None
    namespace, manifest_id, hashes = row.split("\t")
    uploaded = node.query(f"SELECT blob_hash FROM system.cas_log WHERE query_id = '{query_id}' "
                          "AND event_type = 'BlobWrite'").split()
    return AbandonedBuild(namespace=namespace, manifest_id=manifest_id,
                          blob_hashes=tuple(h for h in hashes.split(",") if h), uploaded_hashes=tuple(uploaded))


def _docker(*args):
    subprocess.run(["docker", *args], capture_output=True, check=True, timeout=120)


@register
class S59GcRebuildUnderLoad(Scenario):
    name = "S59"
    title = "GC rebuild under load"
    priority = "P1"
    compose_variant = "gc_shards8"

    param_table = {
        "dev": {"rows": 100, "payload_bytes": 1024, "dropped_rows": 100000, "warm_batches": 6, "post_batches": 6,
                "delete_at": 4, "merge_every": 3, "max_batches": 300, "pause_s": 0.2, "rebuild_timeout_s": 600,
                "unaccounted_waits": 3, "wait_polls": 600, "abandon_body_mb": 32, "abandon_limit_bps": 1000000,
                "abandon_kill_at_bytes": 8000000, "going_out_timeout_s": 120, "restart_timeout_s": 240,
                "reclaim_rounds": 6},
        "ci": {"rows": 200, "payload_bytes": 2048, "dropped_rows": 400000, "warm_batches": 20, "post_batches": 20,
               "delete_at": 12, "merge_every": 4, "max_batches": 400, "pause_s": 0.2, "rebuild_timeout_s": 900,
               "unaccounted_waits": 4, "wait_polls": 1200, "abandon_body_mb": 32, "abandon_limit_bps": 1000000,
               "abandon_kill_at_bytes": 8000000, "going_out_timeout_s": 120, "restart_timeout_s": 240,
               "reclaim_rounds": 6},
        "full": {"rows": 200, "payload_bytes": 4096, "dropped_rows": 400000, "warm_batches": 60, "post_batches": 60,
                 "delete_at": 30, "merge_every": 5, "max_batches": 600, "pause_s": 0.2, "rebuild_timeout_s": 1800,
                 "unaccounted_waits": 6, "wait_polls": 3600, "abandon_body_mb": 32, "abandon_limit_bps": 1000000,
                 "abandon_kill_at_bytes": 8000000, "going_out_timeout_s": 120, "restart_timeout_s": 240,
                 "reclaim_rounds": 6},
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

        writers = [
            _Writer(cl.node1, kept["a"], rows=rows, payload_bytes=payload, delete_at=int(p["delete_at"]),
                    merge_every=int(p["merge_every"]), max_batches=int(p["max_batches"]), pause_s=float(p["pause_s"])),
            _Writer(cl.node2, kept["b"], rows=rows, payload_bytes=payload, delete_at=int(p["delete_at"]),
                    merge_every=int(p["merge_every"]), max_batches=int(p["max_batches"]), pause_s=float(p["pause_s"])),
        ]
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
            window = [b - a for a, b in zip(at_request, [w.batches for w in writers])]
            self._rebuild_verdicts(result, outcome, window, "under load", "rebuild")
            _wait_batches(writers, min(w.batches for w in writers) + int(p["post_batches"]), max_polls=int(p["wait_polls"]))
            self._abandoned_build_phase(ctx, result, cl, writers, p)
        except gc_rebuild.RebuildError as e:
            result.add(Verdict.check("rebuild was queued and its round finished", "a finished Rebuild round",
                                     f"{type(e).__name__}: {e}", False))
            return
        finally:
            for w in writers:
                w.finish()

        result.add(Verdict.check(
            "no write failed during the rebuilds", "0 errors", [w.errors for w in writers],
            not any(w.errors for w in writers), "inserts, OPTIMIZE and ALTER DELETE of both servers"))
        end = _common.standard_end(ctx, result, list(kept.values()))
        self._oracle(result, cl, kept, writers, rows_per_batch=rows, payload=payload, name="after the rebuilds and the drain")
        result.observations["fsck_after_convergence"] = self._pool_verdicts(result, cl, end, int(p["unaccounted_waits"]))
        self._refused_on_follower(ctx, result, cl, kept, writers, rows, payload)

    def _rebuild_verdicts(self, result, outcome, window, label, key):
        result.observations[key] = {
            "leader": outcome.leader_container, "round_attempt_id": outcome.round_attempt_id,
            "status": outcome.status, "error": outcome.error, "counters": outcome.counters}
        result.add(Verdict.check(
            f"the rebuild round succeeded ({label})", "RoundFinish Ok, committed",
            f"status={outcome.status} committed={outcome.is_committed}",
            outcome.succeeded and outcome.is_committed, outcome.error))
        counters = outcome.counters
        result.add(Verdict.check(
            f"the rebuild counted the live tables ({label})", "namespaces_read >= 2 and refs_committed > 0",
            counters, counters.get("namespaces_read", 0) >= 2 and counters.get("refs_committed", 0) > 0,
            "the ReplayOwners phase metrics"))
        shards_verdict(result, counters)
        result.add(Verdict.check(
            f"inserts completed between the request and the end of the round ({label})", "> 0 on each live server",
            window, all(n > 0 for n in window),
            "the pool stays in service; a server whose writer did not move may not have been under load"))

    def _abandoned_build_phase(self, ctx, result, cl, writers, p):
        leader, _ = gc_rebuild.find_leader(cl.nodes(), _DISK)
        follower = next(n for n in cl.nodes() if n is not leader)
        live_writer = next(w for w in writers if w.node is leader)
        paused_writer = next(w for w in writers if w.node is follower)
        follower.command(
            f"CREATE TABLE {_ABANDONED} (k UInt64, a String CODEC(NONE), b String CODEC(NONE)) ENGINE = MergeTree "
            f"ORDER BY k SETTINGS storage_policy = 'ca', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0")
        body_bytes = int(p["abandon_body_mb"]) * 1024 * 1024
        kill_at = int(p["abandon_kill_at_bytes"])

        paused_writer.pause()
        try:
            ins = _PacedInsert(follower, f"INSERT INTO {_ABANDONED} {_incompressible_rows(5900, body_bytes // 1024)}",
                               dict(_PACED_SETTINGS, query_id=_ABANDONED_QUERY_ID,
                                    max_remote_write_network_bandwidth=int(p["abandon_limit_bps"])), 900)
            ins.start()
            sent = None
            deadline = time.monotonic() + float(p["going_out_timeout_s"])
            while time.monotonic() < deadline and ins.is_alive():
                sent = _throttled_bytes(follower, _ABANDONED_QUERY_ID)
                if sent is not None and max(kill_at, _BURST_BYTES) <= sent < body_bytes // 2:
                    break
                _POLL.wait(0.5)
            else:
                sent = None
            build = _abandoned_build(follower, _ABANDONED_QUERY_ID) if sent is not None else None
            if build is None:
                result.add(Verdict.inconclusive(
                    "the INSERT was precommitted and uploading when the kill was due",
                    f"{kill_at} <= throttled bytes < {body_bytes // 2} and a PrecommitAdd row",
                    f"throttled {sent}, insert error {ins.error}"))
                follower.command(f"KILL QUERY WHERE query_id = '{_ABANDONED_QUERY_ID}' SYNC")
                return
            result.observations["abandoned_build"] = {
                "manifest_key": build.manifest_key, "blob_hashes": list(build.blob_hashes),
                "uploaded_hashes": list(build.uploaded_hashes), "throttled_bytes_at_kill": sent}
            ctx.log(f"S59: SIGKILL {follower.container} with {sent} B of the paced INSERT sent")
            _docker("kill", "-s", "KILL", follower.container)
            ins.join(60)

            at_request = live_writer.batches
            outcome = gc_rebuild.rebuild([leader], _DISK, force=True, timeout_s=float(p["rebuild_timeout_s"]))
            self._rebuild_verdicts(result, outcome, [live_writer.batches - at_request], "a server killed mid-insert",
                                   "rebuild_with_abandoned_build")
            result.add(Verdict.check(
                "the rebuild counted the abandoned build as an unfinished part", "precommits_live >= 1",
                outcome.counters.get("precommits_live"), outcome.counters.get("precommits_live", 0) >= 1))
            before = present_keys(lifecycle.fsck_detail(container=leader.container), build.keys())
            uploaded = {blob_key(h) for h in build.uploaded_hashes}
            result.observations["abandoned_keys_before_restart"] = before
            result.add(Verdict.check(
                "fsck lists the abandoned build's manifest as unreferenced while its server is down", "unreachable",
                before.get(build.manifest_key), before.get(build.manifest_key) == "unreachable"))
            result.add(Verdict.check(
                "fsck lists bodies the abandoned build uploaded, none reachable", ">= 1 listed, 0 reachable",
                {k: before.get(k) for k in sorted(uploaded)},
                any(k in before for k in uploaded) and not any(before.get(k) == "reachable" for k in uploaded)))
        finally:
            subprocess.run(["docker", "start", follower.container], capture_output=True, timeout=120)
            healthy = cluster_boot.wait_healthy(cl, timeout_s=float(p["restart_timeout_s"]), log_fn=ctx.log)
            if healthy:
                self._wait_replicas_writable(follower, float(p["restart_timeout_s"]))
            paused_writer.resume()
        if not healthy:
            result.add(Verdict.check("the killed server answers again", f"within {p['restart_timeout_s']} s", "no answer", False))
            return
        self._abandoned_build_reclaimed(result, cl, leader, follower, build, int(p["reclaim_rounds"]))

    def _wait_replicas_writable(self, node, timeout_s):
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            try:
                if node.scalar("SELECT count() FROM system.replicas WHERE is_readonly") == "0":
                    return
            except QueryError:
                pass
            _POLL.wait(1.0)

    def _abandoned_build_reclaimed(self, result, cl, leader, follower, build, bound):
        follower.query("SYSTEM FLUSH LOGS", timeout=120)
        removed = follower.scalar(
            "SELECT reason FROM system.cas_log WHERE event_type = 'PrecommitRemove' "
            f"AND namespace = '{build.namespace}' AND manifest_id = '{build.manifest_id}' LIMIT 1")
        result.add(Verdict.check("the restarted server removed the abandoned build's precommit",
                                 "PrecommitRemove WriterSuperseded", removed or "no row", removed == "WriterSuperseded"))
        above = convergence.highest_committed_round(cl.nodes()) or 0
        rounds, left = [], None
        for _ in range(bound):
            try:
                rounds += convergence.wait_for_committed_rounds(cl.nodes(), above_round=above, need=1, timeout_s=600)
            except convergence.RoundWaitTimeout as e:
                result.note_anomaly(f"S59: round wait after the restart timed out: {e}")
                break
            above = max(rounds)
            left = leftovers(present_keys(lifecycle.fsck_detail(container=leader.container), build.keys()))
            if not left:
                break
        result.observations["abandoned_reclaim_rounds"] = rounds
        result.add(Verdict.check(
            "the abandoned build's manifest and bodies are gone", f"none listed within {bound} committed rounds",
            f"left {left} after rounds {rounds}", left == [],
            "3 rounds are needed: fold the removal and condemn, delete the bodies, delete the intents"))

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

    def _pool_verdicts(self, result, cl, end, waits):
        detail = end.get("fsck_detail") or {}
        if not detail:
            result.add(Verdict.inconclusive("fsck of the drained pool", "status Ok", "the final detailed fsck is unavailable"))
        else:
            result.add(Verdict.check("fsck status after the drain", "Ok", detail.get("status"), detail.get("status") == "Ok",
                                     f"first_failure_reason={detail['first_failure_reason']}"))
            result.add(Verdict.check("no dangling reference", "0", detail.get("dangling"), detail.get("dangling") == 0))
            kind, why = fsck_mod.stale_edge_verdict(detail, detail=True)
            result.add(Verdict.check("no stale edge", "clean", kind, kind == "clean", why))

        def surplus(row):
            listed, reachable = row.get("blobs_listed_stored_bytes"), row.get("blobs_reachable_stored_bytes")
            return None if listed is None or reachable is None else listed - reachable

        history = []
        row = {}
        for attempt in range(waits + 1):
            row = _sql_fsck(cl.node1)
            history.append({"unaccounted": row.get("blobs_unaccounted"), "surplus_bytes": surplus(row)})
            settled = row.get("blobs_unaccounted") == 0 and surplus(row) is not None and surplus(row) <= _STORED_BYTES_TOLERANCE
            if settled or attempt == waits:
                break
            above = convergence.highest_committed_round(cl.nodes()) or 0
            try:
                convergence.wait_for_committed_rounds(cl.nodes(), above_round=above, need=2, timeout_s=600)
            except convergence.RoundWaitTimeout as e:
                result.note_anomaly(f"S59: round wait before attempt {attempt + 1} timed out: {e}")
                break
        result.observations["sql_fsck_history"] = history
        result.observations["sql_fsck_final"] = row

        result.add(Verdict.check(
            "SYSTEM CAS FSCK is Ok and nothing referenced is missing",
            "status Ok, blobs_missing 0, manifests_missing_or_mismatched 0",
            {k: row[k] for k in ("status", "first_failure_reason", "blobs_missing", "manifests_missing_or_mismatched")},
            row["status"] == "Ok" and row["blobs_missing"] == 0 and row["manifests_missing_or_mismatched"] == 0))
        unaccounted = row.get("blobs_unaccounted")
        if unaccounted is None:
            result.add(Verdict.inconclusive("no unaccounted blob after the orphan sweep and GC rounds", "0",
                                            "the scan did not measure blobs_unaccounted"))
        else:
            result.add(Verdict.check(
                "no unaccounted blob after the orphan sweep and GC rounds", "0", f"history {history}", unaccounted == 0,
                f"up to {waits} waits of two committed rounds each"))
        name = "stored blob bytes equal the bytes live parts reference"
        expected = f"blobs_listed_stored_bytes - blobs_reachable_stored_bytes <= {_STORED_BYTES_TOLERANCE} B"
        if surplus(row) is None:
            result.add(Verdict.inconclusive(name, expected, "the scan did not measure both byte counts"))
        else:
            result.add(Verdict.check(
                name, expected,
                f"listed {row['blobs_listed_stored_bytes']} B, reachable {row['blobs_reachable_stored_bytes']} B, "
                f"intents {row.get('intents_stored_bytes')} B, unreferenced blobs {row.get('blobs_unreferenced')}, "
                f"unreferenced manifests {row.get('manifests_unreferenced')}",
                surplus(row) <= _STORED_BYTES_TOLERANCE, f"SYSTEM CAS FSCK on {cl.node1.container}"))
        return row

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
