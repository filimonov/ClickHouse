from soak.fsck import parse_fsck_summary, parse_dryrun
from tests.fsck_samples import CLEAN_DRYRUN_OUTPUT, CLEAN_FSCK_LINE, DETAIL_FSCK_LINE, REFUSED_SHARD_LINE, fsck_line


def test_parse_fsck_summary():
    line = fsck_line(blobs_reachable=18432, blobs_unreferenced=211, blobs_listed_stored_bytes=5500000000,
                     intents_stored_bytes=100, referenced_payload_bytes=8200000000, blobs_referenced=12000,
                     blob_references=18000)
    r = parse_fsck_summary(line)
    assert r["dangling"] == 0 and r["unreachable"] == 211 and r["reachable"] == 18432
    assert r["distinct_blobs"] == 12000 and r["total_blob_refs"] == 18000
    assert r["referenced_logical_bytes"] == 8200000000
    assert r["status"] == "Ok" and r["reason_code"] == "None"


def test_dangling_is_the_sum_of_missing_blobs_and_manifests():
    r = parse_fsck_summary(fsck_line(status="Failed", reason_code="BlobMissing", blobs_missing=2, manifests_missing=3))
    assert r["dangling"] == 5 and r["status"] == "Failed" and r["reason_code"] == "BlobMissing"


def test_physical_bytes_is_the_sum_of_listed_blobs_and_intents():
    r = parse_fsck_summary(fsck_line(blobs_listed_stored_bytes=700, intents_stored_bytes=30))
    assert r["physical_bytes"] == 730


def test_a_derived_value_is_absent_when_a_part_is_absent():
    line = " ".join(t for t in CLEAN_FSCK_LINE.split() if not t.startswith("manifests_missing="))
    assert "dangling" not in parse_fsck_summary(line)


def test_every_harness_name_maps_to_a_key_of_the_real_line():
    from soak.fsck import _HARNESS_NAMES
    printed = {tok.split("=", 1)[0] for tok in DETAIL_FSCK_LINE.split()}
    assert set(_HARNESS_NAMES.values()) <= printed


def test_null_is_none_not_zero():
    assert parse_fsck_summary(CLEAN_FSCK_LINE)["stale_edge"] is None
    assert parse_fsck_summary(DETAIL_FSCK_LINE)["stale_edge"] == 0


def test_parse_fsck_summary_partial():
    r = parse_fsck_summary(fsck_line(status="Failed", reason_code="ScanPartial", is_partial=1, blobs_reachable=100))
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


def test_a_refused_shard_keeps_its_detail_and_a_null_count():
    r = parse_dryrun("blobs_previewed=0\nis_snapshot_adopted=1\n" + REFUSED_SHARD_LINE + "\n")
    shard = r["shards"][0]
    assert shard["blobs_previewed"] is None and shard["status"] == "Failed" and shard["reason_code"] == "GcRunCorrupted"
    assert shard["detail"].startswith("CAS GC: the adopted run")
