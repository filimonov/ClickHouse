"""S59's own logic: the writers' statements, the oracle query, the reclaim check and the size margin of its scales."""

import json
import threading

import pytest

from scenarios.cards import s59_gc_rebuild_under_load as card
from scenarios.framework.report import ScenarioResult


class _Node:
    container = "ch1"

    def __init__(self, fail_on=None):
        self.statements = []
        self.fail_on = fail_on

    def command(self, sql, timeout=None, settings=None):
        self.statements.append((sql, settings))
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("boom")

    query = command


def _writer(node, **kw):
    args = dict(rows=10, payload_bytes=4, delete_at=3, merge_every=2, max_batches=5, pause_s=0)
    args.update(kw)
    return card._Writer(node, "t", **args)


def test_writer_inserts_disjoint_id_ranges_merges_and_deletes_once():
    node = _Node()
    w = _writer(node)
    w.run()
    sqls = [s for s, _ in node.statements]
    inserts = [s for s in sqls if s.startswith("INSERT")]
    assert [("number + %d" % (i * 10)) in inserts[i] for i in range(5)] == [True] * 5
    assert sum(s.startswith("OPTIMIZE") for s in sqls) == 2          # after batches 2 and 4
    deletes = [(s, st) for s, st in node.statements if s.startswith("ALTER")]
    assert len(deletes) == 1 and "id < 30 AND id % 7 = 3" in deletes[0][0] and deletes[0][1] == {"mutations_sync": 2}
    assert (w.batches, w.delete_cutoff, w.errors) == (5, 30, [])
    # The delete comes after the third insert and before the fourth.
    assert sqls.index(inserts[2]) < sqls.index(deletes[0][0]) < sqls.index(inserts[3])


def test_writer_records_a_failed_statement_and_stops():
    w = _writer(_Node(fail_on="ALTER"))
    w.run()
    assert w.errors and "boom" in w.errors[0]
    assert w.batches == 3


def test_oracle_query_removes_only_the_mutated_ids():
    q = card.expected_checksum_query(300, 200, 8)
    assert "numbers(300)" in q and "NOT (number < 200 AND number % 7 = 3)" in q and "repeat('x', 8)" in q


def test_the_batch_and_the_oracle_derive_the_payload_the_same_way():
    batch = card._batch(100, 5, 8)
    assert card._payload_expr("number + 100", 8) in batch
    assert card._payload_expr("number", 8) in card.expected_checksum_query(5, 0, 8)


def test_every_scale_sets_every_parameter():
    table = card.S59GcRebuildUnderLoad.param_table
    assert set(table["dev"]) == set(table["ci"]) == set(table["full"])


class _Cluster:
    def __init__(self, node):
        self.node1 = node

    def nodes(self):
        return [self.node1]


class _FsckNode(_Node):
    """Answers `SYSTEM CAS FSCK` with the given rows, one per call; the last row repeats."""

    def __init__(self, rows):
        super().__init__()
        self.rows = list(rows)

    def query(self, sql, timeout=None, settings=None):
        assert sql == "SYSTEM CAS FSCK ca" and settings == {"default_format": "JSONEachRow"}
        row = self.rows.pop(0) if len(self.rows) > 1 else self.rows[0]
        return json.dumps(row) + "\n"


def _fsck_row(**kw):
    row = {"status": "Ok", "first_failure_reason": "", "blobs_missing": 0, "manifests_missing_or_mismatched": 0,
           "blobs_unaccounted": 0,
           "blobs_unreferenced": 0, "manifests_unreferenced": 0, "blobs_listed_stored_bytes": 1000,
           "blobs_reachable_stored_bytes": 1000, "intents_stored_bytes": 0}
    row.update(kw)
    return row


def _pool_verdicts(monkeypatch, rows, waits=0):
    rounds = []
    monkeypatch.setattr(card.convergence, "highest_committed_round", lambda nodes: 7)
    monkeypatch.setattr(card.convergence, "wait_for_committed_rounds",
                        lambda nodes, above_round, need, timeout_s: rounds.append(above_round) or [8, 9])
    result = ScenarioResult(scenario="S59", title="t", priority="P1", seed=1)
    detail = {"status": "Ok", "first_failure_reason": "", "dangling": 0, "stale_edge": 0}
    card.S59GcRebuildUnderLoad()._pool_verdicts(result, _Cluster(_FsckNode(rows)), {"fsck_detail": detail}, waits)
    return {v.name: v for v in result.verdicts}, rounds


CLEAN = "SYSTEM CAS FSCK is Ok and nothing referenced is missing"
BYTES = "stored blob bytes equal the bytes live parts reference"
UNACCOUNTED = "no unaccounted blob after the orphan sweep and GC rounds"


def test_bytes_pass_when_the_stored_bytes_are_the_reachable_ones(monkeypatch):
    verdicts, rounds = _pool_verdicts(monkeypatch, [_fsck_row()])
    assert [verdicts[n].status for n in (CLEAN, BYTES, UNACCOUNTED)] == ["pass"] * 3
    assert rounds == []


def test_bytes_fail_when_an_unreferenced_body_survives_the_rounds(monkeypatch):
    verdicts, rounds = _pool_verdicts(monkeypatch, [_fsck_row(blobs_listed_stored_bytes=1001)], waits=2)
    assert verdicts[BYTES].status == "fail"
    assert rounds == [7, 7]


def test_bytes_pass_once_the_rounds_reclaim_the_rest(monkeypatch):
    rows = [_fsck_row(blobs_listed_stored_bytes=5000, blobs_unaccounted=3), _fsck_row()]
    verdicts, rounds = _pool_verdicts(monkeypatch, rows, waits=3)
    assert verdicts[BYTES].status == "pass" and verdicts[UNACCOUNTED].status == "pass"
    assert rounds == [7]


def test_a_missing_blob_or_a_failed_scan_fails_the_clean_check(monkeypatch):
    assert _pool_verdicts(monkeypatch, [_fsck_row(blobs_missing=1)])[0][CLEAN].status == "fail"
    assert _pool_verdicts(monkeypatch, [_fsck_row(status="Failed", first_failure_reason="StaleReferences")])[0][CLEAN].status == "fail"


def test_a_missing_or_mismatched_manifest_fails_the_clean_check(monkeypatch):
    assert _pool_verdicts(monkeypatch, [_fsck_row(manifests_missing_or_mismatched=1)])[0][CLEAN].status == "fail"


def test_an_unmeasured_byte_count_is_inconclusive(monkeypatch):
    verdicts, _ = _pool_verdicts(monkeypatch, [_fsck_row(blobs_reachable_stored_bytes=None)])
    assert verdicts[BYTES].status == "inconclusive"


def test_unaccounted_blobs_fail_and_an_unmeasured_count_is_inconclusive(monkeypatch):
    assert _pool_verdicts(monkeypatch, [_fsck_row(blobs_unaccounted=2)])[0][UNACCOUNTED].status == "fail"
    assert _pool_verdicts(monkeypatch, [_fsck_row(blobs_unaccounted=None)])[0][UNACCOUNTED].status == "inconclusive"


def test_keys_of_a_build_from_its_cas_log_row():
    ns = "ca_soak_ch2/store/073/073443fc-6b77-4727-bbb4-826c34c9ecc6@cas@"
    assert card.manifest_key(ns, "1:26:3") == f"cas/manifests/{ns}/0000000000000001-000000000000001a/000003.zst"
    assert card.blob_key("ch128:3810ba182e306688e74fb6a903c1cba9") == "blobs/ch128/38/3810ba182e306688e74fb6a903c1cba9"


def _detail(*rows):
    return {"detail": [{"class": c, "key": "soak_pool/" + k, "size": 1} for c, k in rows]}


def test_present_keys_ignore_other_objects_and_report_the_class():
    build = card.AbandonedBuild(namespace="ns", manifest_id="1:1:1", blob_hashes=("ch128:aa11", "ch128:bb22"))
    detail = _detail(("unreachable", build.manifest_key), ("awaiting-gc", "blobs/ch128/aa/aa11"),
                     ("reachable", "blobs/ch128/cc/cc33"))
    assert card.present_keys(detail, build.keys()) == {build.manifest_key: "unreachable",
                                                        "blobs/ch128/aa/aa11": "awaiting-gc"}


def test_a_key_a_live_part_shares_is_not_a_leftover():
    build = card.AbandonedBuild(namespace="ns", manifest_id="1:1:1", blob_hashes=("ch128:aa11", "ch128:bb22"))
    present = card.present_keys(_detail(("reachable", "blobs/ch128/aa/aa11"), ("pending-gc", "blobs/ch128/bb/bb22")),
                                build.keys())
    assert card.leftovers(present) == ["blobs/ch128/bb/bb22"]


def test_shards_verdict_requires_several_shards():
    result = ScenarioResult(scenario="S59", title="t", priority="P1", seed=1)
    card.shards_verdict(result, {"gc_shards": 8})
    card.shards_verdict(result, {"gc_shards": 1})
    card.shards_verdict(result, {})
    assert [v.status for v in result.verdicts] == ["pass", "fail", "fail"]


class _BlockingNode(_Node):
    """`command` blocks on `release` for INSERTs, so a test can hold a writer inside a statement."""

    def __init__(self):
        super().__init__()
        self.entered = threading.Event()
        self.release = threading.Event()

    def command(self, sql, timeout=None, settings=None):
        super().command(sql, timeout, settings)
        if sql.startswith("INSERT"):
            self.entered.set()
            assert self.release.wait(10)


def test_pause_waits_for_the_statement_in_flight_and_holds_the_next_until_resume():
    node = _BlockingNode()
    w = _writer(node, max_batches=100, merge_every=1000, delete_at=1000)
    w.start()
    assert node.entered.wait(10)
    paused = threading.Event()
    threading.Thread(target=lambda: (w.pause(), paused.set()), daemon=True).start()
    assert not paused.wait(0.3)          # the INSERT in flight holds the pause
    node.release.set()
    assert paused.wait(10)
    held = w.batches
    assert not threading.Event().wait(0.3) and w.batches == held
    w.resume()
    deadline = threading.Event()
    for _ in range(100):
        if w.batches > held:
            break
        deadline.wait(0.05)
    w.finish()
    assert w.batches > held and w.errors == []


def test_finish_ends_a_paused_writer():
    w = _writer(_Node(), max_batches=100)
    w.pause()
    w.start()
    w.finish()
    assert not w.is_alive() and w.batches == 0
