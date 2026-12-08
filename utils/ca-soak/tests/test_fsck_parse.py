import pytest

from soak.fsck import FsckNotMeasured, FsckOldFormat, measured, parse_dryrun, parse_fsck_row, parse_fsck_summary
from tests.fsck_samples import (CLEAN_DRYRUN_OUTPUT, CLEAN_FSCK_LINE, DETAIL_FSCK_LINE, MIGRATE_POOL_LINE,
                                OLD_FORMAT_FSCK_LINE, REFUSED_SHARD_LINE, UNMEASURED_CLEAN_FSCK_LINE, fsck_line)


def test_parse_fsck_summary():
    line = fsck_line(blobs_reachable=18432, blobs_unreferenced=211, blobs_listed_stored_bytes=5500000000,
                     intents_stored_bytes=100, blob_references_payload_bytes=8200000000, blobs_referenced=12000,
                     blob_references=18000)
    r = parse_fsck_summary(line)
    assert r["dangling"] == 0 and r["unreachable"] == 211 and r["reachable"] == 18432
    assert r["distinct_blobs"] == 12000 and r["total_blob_refs"] == 18000
    assert r["referenced_logical_bytes"] == 8200000000
    assert r["status"] == "Ok" and r["first_failure_reason"] == ""


def test_dangling_is_the_sum_of_missing_blobs_and_manifests():
    r = parse_fsck_summary(fsck_line(status="Failed", first_failure_reason="BlobMissing", blobs_missing=2,
                                     manifests_missing_or_mismatched=3))
    assert r["dangling"] == 5 and r["status"] == "Failed" and r["first_failure_reason"] == "BlobMissing"


def test_physical_bytes_is_the_sum_of_listed_blobs_and_intents():
    r = parse_fsck_summary(fsck_line(blobs_listed_stored_bytes=700, intents_stored_bytes=30))
    assert r["physical_bytes"] == 730


def test_a_derived_value_is_absent_when_a_part_is_absent():
    line = " ".join(t for t in CLEAN_FSCK_LINE.split() if not t.startswith("manifests_missing_or_mismatched="))
    assert "dangling" not in parse_fsck_summary(line)


def test_every_harness_name_maps_to_a_key_of_the_real_line():
    from soak.fsck import _HARNESS_NAMES
    printed = {tok.split("=", 1)[0] for tok in DETAIL_FSCK_LINE.split()}
    assert set(_HARNESS_NAMES.values()) <= printed


def test_an_unmeasured_value_is_an_absent_key_not_a_zero():
    summary = parse_fsck_summary(CLEAN_FSCK_LINE)
    assert "stale_edge" not in summary and "blobs_with_stale_references" not in summary
    assert parse_fsck_summary(DETAIL_FSCK_LINE)["stale_edge"] == 0


def test_a_line_with_nothing_measured_has_no_counts_and_measured_raises():
    r = parse_fsck_summary(UNMEASURED_CLEAN_FSCK_LINE)
    assert r["status"] == "Ok" and r["partial"] == 0
    assert not any(k in r for k in ("reachable", "unreachable", "dangling", "pending_gc", "physical_bytes"))
    for key in ("reachable", "unreachable", "dangling"):
        with pytest.raises(FsckNotMeasured):
            measured(r, key)


def test_measured_returns_a_measured_zero():
    assert measured(parse_fsck_summary(CLEAN_FSCK_LINE), "unreachable") == 0


def test_the_split_of_unreferenced_keeps_the_blob_count_under_the_harness_name():
    r = parse_fsck_summary(fsck_line(blobs_unreferenced=5, manifests_unreferenced=9))
    assert r["unreachable"] == 5 and r["manifests_unreferenced"] == 9


def test_a_literal_null_is_rejected_as_an_older_build():
    """The old format printed `NULL`. Reading it as `None` would mix builds silently; the harness names the
    format instead of guessing."""
    with pytest.raises(FsckOldFormat):
        parse_fsck_summary(OLD_FORMAT_FSCK_LINE)
    with pytest.raises(FsckOldFormat):
        parse_dryrun("blobs_previewed=0\nis_snapshot_adopted=1\ngc_shard=1 blobs_previewed=NULL status=Failed reason_code=GCRunCorrupted\n")


def test_a_row_drops_its_nulls_like_the_tool_line():
    row = {"disk_name": "ca", "status": "Ok", "first_failure_reason": "", "is_partial": 0, "blobs_reachable": 4,
           "blobs_missing": 0, "manifests_missing_or_mismatched": 0, "blobs_unreferenced": None,
           "blobs_with_stale_references": None}
    r = parse_fsck_row(row)
    assert r["reachable"] == 4 and r["dangling"] == 0
    assert "unreachable" not in r and "stale_edge" not in r and "disk_name" not in r


def test_the_golden_migrate_line_parses_as_name_value_pairs_with_intents_confirmed():
    r = parse_fsck_summary(MIGRATE_POOL_LINE)
    assert r["status"] == "Ok" and r["reason_code"] == "None"
    assert r["intents_confirmed"] == 3
    assert "blobs_scheduled_for_deletion" not in r


def test_a_dryrun_without_its_header_is_not_a_zero_preview():
    with pytest.raises(FsckNotMeasured):
        parse_dryrun("gc_shard=0 blobs_previewed=0 status=Ok reason_code=None\n")


def test_parse_fsck_summary_partial():
    r = parse_fsck_summary(fsck_line(status="Failed", first_failure_reason="ScanPartial", is_partial=1, blobs_reachable=100))
    assert r["partial"] == 1
    assert r["reachable"] == 100
    assert r["reason"] == "ScanPartial"


def test_parse_dryrun():
    out = ("blobs_previewed=2\nis_snapshot_adopted=1\ngc_shard=0 blobs_previewed=2 status=Ok reason_code=None\n"
           "Unreachable\tpool/blobs/ab/abcd\t100\nCandidate\tpool/blobs/cd/cdef\t40\n")
    r = parse_dryrun(out)
    assert r["blobs_previewed"] == 2 and r["is_snapshot_adopted"] == 1
    assert {e["object_key"] for e in r["entries"]} == {"pool/blobs/ab/abcd", "pool/blobs/cd/cdef"}
    assert {e["blob_state"] for e in r["entries"]} == {"Unreachable", "Candidate"}
    assert r["entries"][0]["stored_bytes"] == 100
    assert r["shards"] == [{"gc_shard": 0, "blobs_previewed": 2, "status": "Ok", "reason_code": "None"}]


def test_parse_dryrun_of_the_real_clean_output():
    r = parse_dryrun(CLEAN_DRYRUN_OUTPUT)
    assert r["blobs_previewed"] == 0 and r["entries"] == []


def test_a_refused_shard_keeps_its_detail_and_has_no_count():
    r = parse_dryrun("blobs_previewed=0\nis_snapshot_adopted=1\n" + REFUSED_SHARD_LINE + "\n")
    shard = r["shards"][0]
    assert "blobs_previewed" not in shard and shard["status"] == "Failed" and shard["reason_code"] == "GCRunCorrupted"
    assert shard["detail"].startswith("CAS GC: the adopted run")
