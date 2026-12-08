"""`intents.gc_both`, `intents.last_fold_row` and the samples `intents.fsck_loop` records from them."""

import json
import time

import pytest

from soak import intents


def _rows(*rows):
    return "\n".join(json.dumps(r) for r in rows) + "\n"


def _gc_run(monkeypatch, answers):
    sent = []

    def fake_q(srv, sql, settings, timeout):
        sent.append((srv, sql))
        return answers[srv]

    monkeypatch.setattr(intents, "_q", fake_q)
    return sent


def test_gc_both_counts_only_ok_rows(monkeypatch):
    # A `TooFewChanges` row carries the round it attempted, one past the committed one; a `NotLeader` row has none.
    _gc_run(monkeypatch, {
        1: _rows({"status": "TooFewChanges", "gc_round_number": 9, "blobs_pending_delete": None}),
        2: _rows({"status": "Ok", "gc_round_number": 7, "blobs_pending_delete": 3},
                 {"status": "NotLeader", "gc_round_number": None, "blobs_pending_delete": None}),
    })
    state = {}
    intents.gc_both("t", state)
    assert state == {"round": 7, "owned": 3}


def test_gc_both_fails_loudly_on_an_ok_row_without_the_round_column(monkeypatch):
    _gc_run(monkeypatch, {1: _rows({"status": "Ok", "round_number": 7, "blobs_pending_delete": 3}), 2: ""})
    with pytest.raises(KeyError):
        intents.gc_both("t", {})


def test_last_fold_row_joins_the_statistics_on_the_generation_of_an_ok_round(monkeypatch):
    sent = []

    def fake_q(srv, sql, settings=None, timeout=180):
        sent.append(sql)
        return _rows({"ts": 100.0, "pending_rows": 4, "condemned_rows": None})

    monkeypatch.setattr(intents, "q", fake_q)
    g = intents.last_fold_row(1)
    assert g == {"ts": 100.0, "pending_rows": 4, "condemned_rows": None}
    sql = sent[0]
    assert "INNER JOIN system.cas_gc AS g" in sql
    assert "g.statistics_generation = f.gc_generation" in sql
    assert "f.status = 'Ok'" in sql and "f.event_type = 'RoundFinish'" in sql


def test_last_fold_row_is_empty_without_a_matching_round(monkeypatch):
    monkeypatch.setattr(intents, "q", lambda srv, sql, settings=None, timeout=180: "")
    assert intents.last_fold_row(1) == {}


def _one_sample(monkeypatch, fsck_row, fold_row):
    samples = []

    def record(rec):
        samples.append(rec)
        intents.STOP.set()

    monkeypatch.setattr(intents, "fsck_online", lambda srv, tag: fsck_row)
    monkeypatch.setattr(intents, "last_fold_row", lambda srv: fold_row)
    monkeypatch.setattr(intents, "record_sample", record)
    monkeypatch.setattr(intents, "log", lambda msg: None)
    intents.STOP.clear()
    try:
        intents.fsck_loop(1, time.time() + 10, every=0)
    finally:
        intents.STOP.clear()
    return samples[0]


def test_fsck_loop_keeps_an_unknown_condemned_count_as_none(monkeypatch):
    rec = _one_sample(monkeypatch, {"status": "Ok", "intents_listed": 2, "reachable": 5, "unreachable": 0, "dangling": 0,
                                    "pending_gc": 0, "awaiting_gc": 0},
                      {"ts": time.time(), "pending_rows": 4, "condemned_rows": None})
    assert rec["gc_pending_rows"] == 4
    assert rec["gc_condemned_rows"] is None


def test_fsck_loop_records_an_unmeasured_fsck_count_as_none_not_zero(monkeypatch):
    # The fsck parser drops a NULL count, e.g. `blobs_unreferenced` while namespaces are unchecked.
    rec = _one_sample(monkeypatch, {"status": "Ok", "intents_listed": 2, "reachable": 5, "dangling": 0},
                      {"ts": time.time(), "pending_rows": 4, "condemned_rows": 6})
    assert rec["reachable"] == 5 and rec["gc_condemned_rows"] == 6
    for k in ("unreachable", "pending_gc", "awaiting_gc"):
        assert rec[k] is None, k
