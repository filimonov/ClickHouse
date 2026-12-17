"""`evidence.fault_summary`: the condemned-rows column and the intents curve with unmeasured counts."""

import json
import os

from soak import evidence

BUCKET = 5000  # 5-minute bucket number; its start is BUCKET * 300 seconds


class FakeNode:
    def __init__(self):
        self.sent = []

    def query(self, sql, timeout=None, settings=None):
        self.sent.append(sql)
        if "FROM system.cas_gc_log WHERE event_type = 'RoundFinish'" in sql:
            return json.dumps({"ts": BUCKET * 300 + 10.0, "status": "Ok", "trigger": "Scheduled", "gc_round_number": 4,
                               "gc_round_attempt_id": "a", "error_code": 0, "error": "", "blobs_deleted": 0,
                               "blob_deletes_answered": 0, "blobs_pending_delete": 3, "mounts_fenced": 0,
                               "duration_ms": 5, "suppressed": 0}) + "\n"
        if "phase = 'ReduceBlobReferences'" in sql:
            return json.dumps({"gc_round_attempt_id": "a", "phase": "ReduceBlobReferences", "phase_metrics": {"is_parent_unconfirmed": 0}}) + "\n"
        if "system.asynchronous_metric_log" in sql:
            return json.dumps({"bucket": BUCKET, "condemned": 17}) + "\n"
        return ""


def _summary(tmp_path, curve=()):
    with open(os.path.join(tmp_path, "intents_curve.jsonl"), "w") as f:
        for r in curve:
            f.write(json.dumps(r) + "\n")
    node = FakeNode()
    text = evidence.fault_summary(str(tmp_path), {1: node}, os.path.join(tmp_path, "faults.jsonl"))
    return text, node


def test_condemned_rows_come_from_the_pool_statistic_over_time(tmp_path):
    text, node = _summary(tmp_path)
    assert any("metric = 'CASPoolBlobsCondemned_ca'" in sql for sql in node.sent)
    line = next(line for line in text.splitlines() if "rounds_with_fold=" in line)
    assert "pending_rows avg=3 max=3" in line
    assert line.endswith("condemned_rows max=17")


def _sample(**kw):
    rec = {"t": "2026-12-08 00:00:00", "server": 1, "intents_listed": 5, "reachable": 1, "unreachable": 0, "dangling": 0,
           "gc_pending_rows": 2, "gc_condemned_rows": None, "gc_row_age_s": 1.0}
    rec.update(kw)
    return rec


def test_unmeasured_intents_count_is_skipped_by_max_and_yields_no_difference(tmp_path):
    text, _ = _summary(tmp_path, [_sample(), _sample(intents_listed=None, dangling=None)])
    assert "samples: 2; max intents_listed=5; max dangling=0" in text
    lines = [line for line in text.splitlines() if "intents_minus_pending_rows=" in line]
    assert "intents_minus_pending_rows=3 " in lines[0]
    assert "intents_minus_pending_rows=None " in lines[1]


class _SilentNode:
    def __init__(self):
        self.sent = []

    def query(self, sql, timeout=None, settings=None):
        self.sent.append(sql)
        return ""


def test_the_rounds_sum_reads_the_per_attempt_condemned_column():
    node = _SilentNode()
    evidence.overlap_summary({1: node}, {})
    sums = [sql for sql in node.sent if "sum(blob_deletes_answered)" in sql]
    assert sums and all("sum(blobs_newly_condemned) AS condemned" in sql for sql in sums)
