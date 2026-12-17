"""`gc-ab/extract.round_metrics`: published phase keys are read strictly, absent phases count 0."""

import importlib.util
import os

import pytest

_PATH = os.path.join(os.path.dirname(__file__), "..", "gc-ab", "extract.py")
_spec = importlib.util.spec_from_file_location("gc_ab_extract", _PATH)
extract = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(extract)

READ_REF_CHANGES_KEYS = [k for k, p in extract.PHASE_OF_KEY.items() if p == "ReadRefChanges"]


def _phase(phase, metrics, status="Ok"):
    body = ",".join(f"'{k}':{v}" for k, v in metrics.items())
    return {"phase": phase, "status": status, "gc_round_attempt_id": "a", "phase_metrics": "{" + body + "}"}


def test_a_phase_the_round_did_not_reach_counts_zero():
    rm = extract.round_metrics([_phase("ReadRefChanges", dict.fromkeys(READ_REF_CHANGES_KEYS, 2))])
    assert rm["ref_log_reads_ahead"] == 2
    assert rm["ref_objects_deleted"] == 0
    assert rm["removed_namespace_objects_deleted"] == 0


def test_an_ok_phase_without_one_of_its_keys_raises():
    metrics = dict.fromkeys(READ_REF_CHANGES_KEYS, 2)
    del metrics["ref_log_reads_inline"]
    with pytest.raises(KeyError, match="ref_log_reads_inline"):
        extract.round_metrics([_phase("ReadRefChanges", metrics)])


def test_a_phase_that_threw_may_lack_keys():
    rm = extract.round_metrics([_phase("ReadRefChanges", {"ref_log_reads_ahead": 1}, status="Failed")])
    assert rm["ref_log_reads_ahead"] == 1
    assert rm["ref_log_reads_inline"] == 0


def test_reading_a_key_outside_the_published_set_raises():
    rm = extract.round_metrics([_phase("ReadRefChanges", dict.fromkeys(READ_REF_CHANGES_KEYS, 2))])
    with pytest.raises(KeyError):
        rm["ref_log_reads_issued"]


def test_a_reduce_row_without_the_removed_head_read_keys_reads_as_zero_and_is_reported_not_measured():
    rm = extract.round_metrics([_phase("ReduceBlobReferences", {"blob_deletes_decided": 1})])
    assert not [k for k in rm if k.startswith(("candidate_head", "pending_head"))]
    assert extract.read_ahead_totals(rm) == (0, 0, 0)
    assert "not measured" in extract.NOT_MEASURED
