"""An fsck value the scan did not measure is an absent key. No reader may turn it into a zero or a pass."""

import pytest

from soak import intents
from soak.fsck import FsckNotMeasured, parse_fsck_summary, stale_edge_verdict
from tests.fsck_samples import CLEAN_FSCK_LINE, DETAIL_FSCK_LINE, UNMEASURED_CLEAN_FSCK_LINE, fsck_line


def test_a_scan_partial_line_is_never_a_proven_empty_stale_edge_class():
    line = fsck_line(DETAIL_FSCK_LINE, status="Failed", first_failure_reason="ScanPartial", is_partial=1,
                     blobs_with_stale_references=None, blobs_with_stale_references_superseded=None,
                     blobs_unreferenced=None)
    for detail in (True, False):
        verdict, _ = stale_edge_verdict(parse_fsck_summary(line), detail=detail)
        assert verdict == "unchecked"


def test_a_parsed_line_without_the_stale_edge_pair_is_unchecked_not_absent_and_not_clean():
    verdict, _ = stale_edge_verdict(parse_fsck_summary(UNMEASURED_CLEAN_FSCK_LINE), detail=True)
    assert verdict == "unchecked"


def test_a_summary_with_an_unmeasured_unreferenced_count_does_not_imply_stale_edge_zero():
    line = fsck_line(CLEAN_FSCK_LINE, blobs_unreferenced=None)
    verdict, _ = stale_edge_verdict(parse_fsck_summary(line), detail=False)
    assert verdict == "unchecked"


def test_the_blob_count_of_the_store_needs_both_counts():
    assert intents.blobs_present({"reachable": 3, "unreachable": 2}) == 5
    for row in ({"reachable": 3}, {"unreachable": 2}, {}):
        with pytest.raises(FsckNotMeasured):
            intents.blobs_present(row)


def test_an_online_row_that_is_not_ok_is_a_finding_even_with_every_count_zero():
    row = parse_fsck_summary(fsck_line(status="Failed", first_failure_reason="ScanPartial", is_partial=1))
    assert intents.hard_findings(row) == {"status": "Failed/ScanPartial"}


def test_an_ok_row_with_zero_counts_has_no_finding():
    assert intents.hard_findings(parse_fsck_summary(CLEAN_FSCK_LINE)) == {}
