"""`observe.gc_log_rows` and `observe.gc_log_all` over `RoundFinish` rows of `system.cas_gc_log`."""

import pytest

from scenarios.framework import observe


class _Node:
    def __init__(self, container, rows):
        self.container = container
        self.rows = rows
        self.sql = []

    def command(self, sql):
        pass

    def query(self, sql):
        self.sql.append(sql)
        cols = sql.split("SELECT ", 1)[1].split(" FROM ", 1)[0].split(", ")
        return "\n".join("\t".join(str(r[c.split(" AS ")[-1]]) for c in cols) for r in self.rows)


class _Cluster:
    def __init__(self, *nodes):
        self._nodes = nodes

    def nodes(self):
        return list(self._nodes)


def _row(status, error_name="OK", error="", **counts):
    row = {"event_time": "2026-12-08 10:00:00", "gc_id": "gc-1", "trigger": "Scheduled", "gc_round_number": 7,
           "status": status, "error_code": 0 if error_name == "OK" else 1, "error_name": error_name, "error": error}
    for c in ("blobs_deleted", "blobs_already_absent", "blobs_replaced", "blobs_spared", "manifests_deleted",
              "blobs_condemned", "blobs_scheduled_for_deletion", "blob_deletes_answered", "blob_delete_failures",
              "mounts_fenced", "anomalies", "duration_microseconds"):
        row[c] = counts.get(c, 0)
    return row


def test_rows_carry_the_round_number_and_status_without_a_reason_code():
    node = _Node("ch1", [_row("Ok", blobs_deleted=3)])
    rows = observe.gc_log_rows(node)
    assert rows[0]["gc_round_number"] == 7 and rows[0]["status"] == "Ok" and rows[0]["blobs_deleted"] == 3
    assert "reason_code" not in node.sql[0]


def test_summary_classifies_each_status():
    node = _Node("ch1", [
        _row("Ok", blobs_deleted=2),
        _row("NotLeader"),
        _row("TooFewChanges"),
        _row("Cancelled", error_name="ABORTED"),
        _row("Failed", error_name="S3_ERROR", error="Access Denied"),
        _row("Failed", error_name="ABORTED", error="gc/state moved during the fold"),
        _row("Failed", error_name="CORRUPTED_DATA", error="merged in-degree < 0"),
        _row("Failed", error_name="LOGICAL_ERROR", error="lease lost"),
    ])
    s = observe.gc_log_all(_Cluster(node))["summary"]
    assert (s["success"], s["not_a_leader"], s["too_few_changes"], s["cancelled"]) == (1, 1, 1, 1)
    # A transient code is benign by its code alone; any other code is a real failure whatever its message says.
    assert (s["failed_benign"], s["failed"]) == (2, 2)
    assert s["rows_total"] == 8 and s["deleted_total"] == 2


def test_a_status_the_reader_does_not_know_fails_loudly():
    with pytest.raises(ValueError, match="Skipped"):
        observe.gc_log_all(_Cluster(_Node("ch1", [_row("Skipped")])))
