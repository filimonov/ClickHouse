"""The violation predicate over `system.cas_log` rows and the per-node counts built on it."""

import os
import re

import pytest

from scenarios.framework import observe
from scenarios.framework.observe import ca_event_counts, ca_event_counts_all, violation

# One entry per condition the audit gates on: (event_type, reason_code).
CONDITIONS = [
    ("ManifestRead", "ObjectAbsent"),
    ("ManifestRead", "ManifestInvalid"),
    ("ManifestRead", "ManifestIdMismatch"),
    ("ManifestRead", "ManifestNamespaceMismatch"),
    ("BlobHeaderValidate", "None"),
    ("BlobHeaderValidate", "BlobReferencedAgain"),
    ("ManifestDelete", "None"),
    ("NamespaceFoldHold", "CheckpointInvalid"),
    ("NamespaceFoldHold", "RefLogInvalid"),
    ("NamespaceFoldHold", "RefLogWitnessLost"),
    ("NamespaceFoldHold", "ManifestMissing"),
    ("NamespaceFoldHold", "ReleasedManifestMissing"),
]


@pytest.mark.parametrize("event_type,reason", CONDITIONS)
def test_failed_row_of_each_condition_is_a_violation(event_type, reason):
    assert violation(event_type, "Failed", reason) == f"{event_type}/{reason}"


def test_the_gated_conditions_are_exactly_the_listed_ones():
    assert sorted(observe.VIOLATION_ROWS) == sorted(CONDITIONS)


def test_the_two_groups_do_not_overlap():
    assert not set(observe.PRODUCED_VIOLATION_ROWS) & set(observe.MAPPED_VIOLATION_ROWS)
    assert {e for e, _ in observe.PRODUCED_VIOLATION_ROWS} == {"ManifestRead", "BlobHeaderValidate"}


@pytest.mark.parametrize("event_type,status,reason", [
    # Ordinary operational failures: the mount is fenced, retried or the removal is rerun.
    ("MountLeaseRenew", "Failed", "FenceLost"),
    ("MountLeaseRenew", "Failed", "None"),
    ("MountRemount", "Failed", "PoolUnreachable"),
    ("MountRemount", "Failed", "None"),
    ("PoolMemberRemove", "Failed", "RetirementUnverified"),
    # A retried conflict is not a failure of the pool.
    ("MountClaim", "Conflict", "SlotFenced"),
    ("BlobDelete", "Conflict", "None"),
    ("NamespaceFoldHold", "Deferred", "RefLogGap"),
    ("NamespaceFoldHold", "Deferred", "HeldManifestMissing"),
    ("NamespaceFoldHold", "Deferred", "PrecommitManifestPending"),
    # The same event type and reason with a status that is not `Failed`.
    ("ManifestDelete", "Ok", "None"),
    ("ManifestDelete", "Skipped", "ObjectAbsent"),
    ("BlobHeaderValidate", "Skipped", "None"),
    ("ManifestRead", "Ok", "None"),
    # A `Failed` row of a violation event type with a reason that is not in the table.
    ("ManifestRead", "Failed", "None"),
    ("NamespaceFoldHold", "Failed", "None"),
])
def test_ordinary_rows_are_not_violations(event_type, status, reason):
    assert violation(event_type, status, reason) is None


class _Node:
    container = "ch1"

    def __init__(self, text=None, error=None):
        self.text, self.error, self.sql = text, error, []

    def query(self, sql, **kwargs):
        self.sql.append(sql)
        if self.error:
            raise self.error
        return self.text


def _tsv(*rows):
    return "\n".join("\t".join(str(x) for x in r) for r in rows)


def test_counts_sum_statuses_per_event_type_and_name_violations():
    node = _Node(_tsv(
        ("ManifestRead", "Failed", "ObjectAbsent", 2),
        ("ManifestRead", "Failed", "ManifestInvalid", 1),
        ("MountLeaseRenew", "Failed", "FenceLost", 5),
        ("MountLeaseRenew", "Ok", "None", 40),
        ("NamespaceFoldHold", "Deferred", "RefLogGap", 3),
        ("NamespaceFoldHold", "Failed", "RefLogInvalid", 1)))
    out = ca_event_counts(node)
    assert out["bad"] == {"ManifestRead/ObjectAbsent": 2, "ManifestRead/ManifestInvalid": 1,
                          "NamespaceFoldHold/RefLogInvalid": 1}
    assert out["by_event_type"] == {"ManifestRead": 3, "MountLeaseRenew": 45, "NamespaceFoldHold": 4}
    assert out["rows"] == 52


def test_counts_query_groups_by_status_and_reason_code():
    node = _Node("")
    ca_event_counts(node, "2026-12-04 10:00:00")
    assert "GROUP BY event_type, status, reason_code" in node.sql[0]
    assert "event_time >= '2026-12-04 10:00:00'" in node.sql[0]


def test_clean_pool_has_rows_and_no_violations():
    out = ca_event_counts(_Node(_tsv(("BlobWrite", "Ok", "None", 10), ("MountLeaseRenew", "Failed", "FenceLost", 1))))
    assert out["bad"] == {} and out["rows"] == 11


def test_cluster_totals_add_the_same_violation_across_nodes():
    class Cluster:
        def nodes(self):
            return [_Node(_tsv(("ManifestRead", "Failed", "ObjectAbsent", 1))),
                    _Node(_tsv(("ManifestRead", "Failed", "ObjectAbsent", 2), ("BlobWrite", "Ok", "None", 4)))]
    out = ca_event_counts_all(Cluster())
    assert out["bad_total"] == {"ManifestRead/ObjectAbsent": 3}
    assert out["rows_total"] == 7


def test_a_schema_error_is_raised_not_read_as_a_clean_log():
    with pytest.raises(RuntimeError):
        ca_event_counts(_Node(error=RuntimeError("Unknown identifier reason_code")))


def test_soak_watch_script_lists_the_same_conditions():
    path = os.path.join(os.path.dirname(__file__), "..", "..", "scripts", "soak_watch.sh")
    text = open(path).read()
    pairs = re.findall(r"\('(\w+)','(\w+)'\)", text.split("violation rows", 1)[1].split("\n", 1)[0])
    assert sorted(pairs) == sorted(CONDITIONS)
