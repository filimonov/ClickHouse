"""S59's own logic: the writers' statements, the oracle query, the reclaim check and the size margin of its scales."""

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


@pytest.mark.parametrize("scale", ["dev", "ci", "full"])
def test_the_dropped_table_outweighs_what_the_writers_can_insert(scale):
    p = card.S59GcRebuildUnderLoad().resolve_params(scale)
    live_most = 2 * p["max_batches"] * p["rows"] * p["payload_bytes"]
    assert p["dropped_rows"] * p["payload_bytes"] >= card._DROPPED_OVER_LIVE * live_most


def test_every_scale_sets_every_parameter():
    table = card.S59GcRebuildUnderLoad.param_table
    assert set(table["dev"]) == set(table["ci"]) == set(table["full"])


class _Cluster:
    def nodes(self):
        return [_Node()]


def _drained(monkeypatch, summary):
    monkeypatch.setattr(card.lifecycle, "fsck_summary", lambda *a, **k: summary)


def _pool_verdicts(monkeypatch, summary, dropped_bytes):
    _drained(monkeypatch, summary)
    result = ScenarioResult(scenario="S59", title="t", priority="P1", seed=1)
    detail = {"status": "Ok", "reason_code": "None", "dangling": 0, "stale_edge": 0}
    card.S59GcRebuildUnderLoad()._pool_verdicts(None, result, _Cluster(), {"fsck_detail": detail}, dropped_bytes, 0)
    return {v.name: v for v in result.verdicts}


def _summary(**kw):
    s = {"status": "Ok", "unaccounted": 0, "blobs_listed_stored_bytes": 100, "referenced_payload_bytes": 100}
    s.update(kw)
    return s


RECLAIMED = "the dropped table's blobs were reclaimed"


def test_reclaim_passes_when_stored_bytes_match_the_referenced_ones(monkeypatch):
    assert _pool_verdicts(monkeypatch, _summary(), 1000)[RECLAIMED].status == "pass"


def test_reclaim_fails_when_the_dropped_tables_bodies_survive(monkeypatch):
    v = _pool_verdicts(monkeypatch, _summary(blobs_listed_stored_bytes=1100), 1000)[RECLAIMED]
    assert v.status == "fail"


def test_reclaim_is_inconclusive_when_the_live_data_hides_the_slack(monkeypatch):
    v = _pool_verdicts(monkeypatch, _summary(referenced_payload_bytes=600, blobs_listed_stored_bytes=700), 1000)[RECLAIMED]
    assert v.status == "inconclusive"


def test_reclaim_is_inconclusive_when_a_byte_count_was_not_measured(monkeypatch):
    s = _summary()
    del s["referenced_payload_bytes"]
    assert _pool_verdicts(monkeypatch, s, 1000)[RECLAIMED].status == "inconclusive"


def test_unaccounted_blobs_fail_and_an_unmeasured_count_is_inconclusive(monkeypatch):
    name = "no unaccounted blob after the orphan sweep and GC rounds"
    assert _pool_verdicts(monkeypatch, _summary(unaccounted=2), 1000)[name].status == "fail"
    s = _summary()
    del s["unaccounted"]
    assert _pool_verdicts(monkeypatch, s, 1000)[name].status == "inconclusive"
