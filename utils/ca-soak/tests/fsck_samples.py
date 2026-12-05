"""Output of `cas-fsck`, `cas-gc-dryrun` and `cas-migrate-pool` in the product's format: a value the scan did
not measure has no pair. Key names and order follow the goldens in `gtest_cas_command_output.cpp`. Tests derive
their lines from these, so a renamed key in the product cannot hide behind a hand-written fixture."""

UNMEASURED_CLEAN_FSCK_LINE = (
    "status=Ok reason_code=None is_partial=0 keys_unparsable=0 intents_unread=0 is_intents_verified=0 "
    "namespaces_creating_stalled=0 namespaces_creating_unproven=0"
)

# Keys and order are the product's; the counts are made up.
MIGRATE_POOL_LINE = (
    "status=Ok reason_code=None min_reader_generation=4 probes_run=0 slots_read=2 blobs_condemned_read=0 "
    "legacy_markers_read=0 blobs_listed=4 intents_confirmed=3 control_objects_written=1 slots_reread=2 "
    "is_min_reader_generation_raised=1 legacy_markers_deleted=0 legacy_markers_changed=0 legacy_markers_absent=0 "
    "is_migrated=1 is_completed=1"
)

CLEAN_FSCK_LINE = (
    "status=Ok reason_code=None is_partial=0 blobs_reachable=4 blobs_missing=0 manifests_missing=0 blobs_unreferenced=0 manifests_unreferenced=0 blobs_pending_delete=0 blobs_awaiting_fold=0 blobs_unaccounted=0 gc_runs_corrupted=0 namespaces_chain_broken=0 keys_unparsable=0 intents_listed=0 intents_current=0 intents_replaced=0 intents_body_gone=0 intents_malformed=0 intents_unread=0 blobs_pending_without_intent=0 blobs_pending_intent_absent=0 blobs_pending_token_rejected=0 blobs_standing_present=0 is_intents_verified=0 legacy_markers=0 legacy_markers_deleted=0 legacy_markers_changed=0 namespace_objects_janitor_pending=0 namespace_objects_janitor_pending_stored_bytes=0 namespaces_janitor_pending=0 namespaces_creating_stalled=0 namespaces_creating_unproven=0 namespaces_unchecked=0 ref_records_walked=12 blobs_listed_stored_bytes=4377903 intents_stored_bytes=0 blobs_reachable_stored_bytes=4377903 referenced_payload_bytes=4376879 blobs_referenced=4 blob_references=4"
)

DETAIL_FSCK_LINE = (
    "status=Ok reason_code=None is_partial=0 blobs_reachable=4 blobs_missing=0 manifests_missing=0 blobs_unreferenced=0 manifests_unreferenced=0 blobs_pending_delete=0 blobs_awaiting_fold=0 blobs_unaccounted=0 blobs_stale_edge=0 blobs_stale_edge_superseded=0 gc_runs_corrupted=0 namespaces_chain_broken=0 keys_unparsable=0 intents_listed=0 intents_current=0 intents_replaced=0 intents_body_gone=0 intents_malformed=0 intents_unread=0 blobs_pending_without_intent=0 blobs_pending_intent_absent=0 blobs_pending_token_rejected=0 blobs_standing_present=0 is_intents_verified=0 legacy_markers=0 legacy_markers_deleted=0 legacy_markers_changed=0 namespace_objects_janitor_pending=0 namespace_objects_janitor_pending_stored_bytes=0 namespaces_janitor_pending=0 namespaces_creating_stalled=0 namespaces_creating_unproven=0 namespaces_unchecked=0 ref_records_walked=12 blobs_listed_stored_bytes=4377903 intents_stored_bytes=0 blobs_reachable_stored_bytes=4377903 referenced_payload_bytes=4376879 blobs_referenced=4 blob_references=4"
)

# What a build older than the one the harness reads prints for an unmeasured value.
OLD_FORMAT_FSCK_LINE = CLEAN_FSCK_LINE + " blobs_stale_edge=NULL"

CLEAN_DRYRUN_OUTPUT = 'blobs_previewed=0\nis_snapshot_adopted=1\ngc_shard=0 blobs_previewed=0 status=Ok reason_code=None\n'

REFUSED_SHARD_LINE = (
    "gc_shard=1 status=Failed reason_code=GcRunCorrupted "
    "detail=CAS GC: the adopted run 'gc/gen/1/run-0' is corrupt"
)


def fsck_line(base: str = CLEAN_FSCK_LINE, **overrides) -> str:
    """`base` with the named pairs replaced. A name the line does not carry is an error, so a fixture cannot
    set a key the product does not print. `None` drops the pair, as the product does for an unmeasured value."""
    pairs = [tok.split("=", 1) for tok in base.split()]
    unknown = set(overrides) - {k for k, _ in pairs}
    assert not unknown, f"the product's line has no {sorted(unknown)}"
    return " ".join(f"{k}={overrides[k]}" if k in overrides else f"{k}={v}"
                    for k, v in pairs if overrides.get(k, "") is not None)
