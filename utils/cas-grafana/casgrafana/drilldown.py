"""CAS / Drilldown: GC, write-path and S3 detail as collapsed rows on one time axis."""
from . import panels as P
from .panels import SETTINGS, OVERVIEW_LINK, r, c, g

GC_WHERE = "disk_name IN ($disk) AND hostName() IN ($host) AND event_type = 'RoundFinish' AND $timeFilter"
BLOB_EVENTS = ("BlobWrite", "BlobReuse", "BlobIntentObserve", "BlobCondemn", "BlobDeleteSchedule", "BlobSpare", "BlobDelete",
               "BlobIntentAdopt", "BlobIntentDelete", "BlobHeaderValidate")
MANIFEST_EVENTS = ("ManifestWrite", "ManifestRead", "ManifestActivate", "ManifestRelease", "ManifestDelete",
                   "RefPublish", "RefRepoint", "RefMove", "RefDrop")
REF_EVENTS = ("PrecommitAdd", "PrecommitRemove", "PrecommitSkip", "NamespaceFoldHold", "GCStateRebuild")
COUNTERS_ROW = "All CAS counters, nonzero in range"
S3_CLASSES = ("Blob", "Manifest", "Root", "GC", "Meta", "Other")
VERBS = ("Put", "Get", "Head", "List", "Delete")


def _has(cls: str, verb: str) -> bool:
    return cls != "Meta" or verb in ("Put", "Delete")


def cas_verb_sum(verb: str) -> str:
    """Sum of the CAS<Class><Verb> keys of a ProfileEvents map: the raw S3* keys miss requests made on pool threads."""
    keys = ", ".join(f"'CAS{cls}{verb}'" for cls in S3_CLASSES if _has(cls, verb))
    return f"arraySum(x -> ProfileEvents[x], [{keys}])"


def gc_finish_ts(title, desc, cols: dict, *, status="Ok", unit="short", w=8, h=8, draw="line") -> dict:
    sel = ", ".join(f'{expr} AS "{label}"' for label, expr in cols.items())
    where = GC_WHERE + (f" AND status = '{status}'" if status else "")
    sql = f"""SELECT toUInt64(event_time) * 1000 AS t, {sel}
FROM clusterAllReplicas('$cluster', system.cas_gc_log)
WHERE {where}
ORDER BY t
{SETTINGS}"""
    return P.raw_ts(title, desc, sql, unit=unit, draw=draw, w=w, h=h)


PHASE_WHERE = "disk_name IN ($disk) AND hostName() IN ($host) AND event_type = 'PhaseFinish'"


def pm_latest(key: str) -> str:
    """Value of a phase_metrics key in the most recent PhaseFinish row that carries it; NULL when no row does."""
    return (f"if(countIf(mapContains(phase_metrics, '{key}')) = 0, NULL, "
            f"argMaxIf(phase_metrics['{key}'], event_time, mapContains(phase_metrics, '{key}')))")


def pm_round(key: str) -> str:
    """Value of a phase_metrics key within one round (rows grouped by round_attempt_id)."""
    return f"maxIf(phase_metrics['{key}'], mapContains(phase_metrics, '{key}'))"


INVENTORY_LATEST_SQL = f"""SELECT {pm_latest('namespaces_with_ref_objects')} AS "Namespaces",
       {pm_latest('seal_namespaces')} AS "Namespaces in seal", {pm_latest('ref_log_keys_listed')} AS "Ref-log keys",
       {pm_latest('ref_keys_listed')} - {pm_latest('ref_log_keys_listed')} AS "Snapshots + checkpoints" /* now */
FROM clusterAllReplicas('$cluster', system.cas_gc_log)
WHERE {PHASE_WHERE} AND event_date >= today() - 7
{SETTINGS}"""

def per_round_total_sql(expr: str, label: str) -> str:
    return f"""SELECT toUInt64(max(event_time)) * 1000 AS t, {expr} AS "{label}"
FROM clusterAllReplicas('$cluster', system.cas_gc_log)
WHERE {PHASE_WHERE} AND $timeFilter
GROUP BY round_attempt_id ORDER BY t
{SETTINGS}"""




NAMESPACES_PER_ROUND_SQL = f"""SELECT t, seen - lagInFrame(seen, 1, seen) OVER (ORDER BY t) + removed AS "Added", removed AS "Removed", changed AS "Changed"
FROM (SELECT toUInt64(max(event_time)) * 1000 AS t, {pm_round('namespaces_with_ref_objects')} AS seen,
             {pm_round('namespace_removals_folded')} AS removed, {pm_round('namespaces_with_folded_logs')} AS changed
      FROM clusterAllReplicas('$cluster', system.cas_gc_log)
      WHERE {PHASE_WHERE} AND $timeFilter
      GROUP BY round_attempt_id)
ORDER BY t
{SETTINGS}"""

NET_CHANGE_SQL = f"""SELECT t, sum(b) OVER (ORDER BY t) AS "Blobs", sum(m) OVER (ORDER BY t) AS "Manifests", sum(r) OVER (ORDER BY t) AS "Ref keys (logs + snapshots)"
FROM (SELECT $timeSeries AS t,
             sum(ProfileEvent_CASBlobHeadMiss) - sum(ProfileEvent_CASBlobDelete) AS b,
             sum(ProfileEvent_CASManifestPut) - sum(ProfileEvent_CASManifestDelete) AS m,
             sum(ProfileEvent_CASRootPut) - sum(ProfileEvent_CASRootDelete) AS r
      FROM clusterAllReplicas('$cluster', system.metric_log)
      WHERE hostName() IN ($host) AND $timeFilter
      GROUP BY t)
ORDER BY t
{SETTINGS}"""


UPLOAD_CLASS = ("multiIf(p2 = 'blobs', 'blobs', p2 = 'cas' AND p3 = 'manifests', 'manifests', p2 = 'cas' AND p3 = 'ns', 'refs (cas/ns)', "
                "p2 = 'gc', 'gc', 'other')")
UPLOADS_FROM = f"""(SELECT event_time, event_date, data_size, splitByChar('/', remote_path)[2] AS p2, splitByChar('/', remote_path)[3] AS p3
      FROM clusterAllReplicas('$cluster', system.blob_storage_log)
      WHERE disk_name IN ($disk) AND hostName() IN ($host) AND event_type IN ('Upload', 'MultiPartUploadWrite') AND $timeFilter)"""

BYTES_BY_CLASS_SQL = f"""SELECT $timeSeries AS t, {UPLOAD_CLASS} AS class, sum(data_size)
FROM {UPLOADS_FROM}
GROUP BY t, class ORDER BY t
{SETTINGS}"""

UPLOADS_TABLE_SQL = f"""SELECT {UPLOAD_CLASS} AS "Class", count() AS "Uploads", sum(data_size) AS "Bytes", round(avg(data_size)) AS "Avg size"
FROM {UPLOADS_FROM}
GROUP BY "Class" ORDER BY "Bytes" DESC
{SETTINGS}"""

GC_STATE_BYTES_SQL = f"""SELECT $timeSeries AS t, concat('gc/', p3) AS prefix, sum(data_size)
FROM {UPLOADS_FROM}
WHERE p2 = 'gc'
GROUP BY t, prefix ORDER BY t
{SETTINGS}"""

BLOB_BYTES_SQL = f"""SELECT $timeSeries AS t,
       sumIf(payload_bytes, event_type = 'BlobWrite') AS "Published",
       sumIf(payload_bytes, event_type = 'BlobReuse') AS "Reused (size known)"
FROM clusterAllReplicas('$cluster', system.cas_log)
WHERE disk_name IN ($disk) AND hostName() IN ($host) AND event_type IN ('BlobWrite', 'BlobReuse') AND $timeFilter
GROUP BY t ORDER BY t
{SETTINGS}"""


def cas_log_events_ts(title: str, desc: str, events: tuple, w: int = 8) -> dict:
    listed = ", ".join(f"'{e}'" for e in events)
    sql = f"""SELECT $timeSeries AS t, toString(event_type) AS event, count()
FROM clusterAllReplicas('$cluster', system.cas_log)
WHERE disk_name IN ($disk) AND hostName() IN ($host) AND event_type IN ({listed}) AND $timeFilter
GROUP BY t, event ORDER BY t
{SETTINGS}"""
    return P.raw_ts(title, desc, sql, table="cas_log", interval="5m", stack=True, draw="bars", w=w)


def net_ts(title: str, desc: str, plus: str, minus: str, label: str) -> dict:
    sql = f"""SELECT t, sum(d) OVER (ORDER BY t) AS "{label}"
FROM (SELECT $timeSeries AS t, sum(ProfileEvent_{plus}) - sum(ProfileEvent_{minus}) AS d
      FROM clusterAllReplicas('$cluster', system.metric_log)
      WHERE hostName() IN ($host) AND $timeFilter
      GROUP BY t)
ORDER BY t
{SETTINGS}"""
    return P.raw_ts(title, desc, sql, table="metric_log", interval="5m")


def bytes_under_prefix_ts(title: str, desc: str, where: str) -> dict:
    sql = f"""SELECT $timeSeries AS t, sum(data_size) AS "Bytes uploaded"
FROM {UPLOADS_FROM}
WHERE {where}
GROUP BY t ORDER BY t
{SETTINGS}"""
    return P.raw_ts(title, desc, sql, table="blob_storage_log", unit="bytes", interval="5m")


def object_rows() -> list:
    latest = P.stat("Inventory, latest round",
                    "Population counts the fold records in `phase_metrics` of the newest round: `namespaces_with_ref_objects`, `seal_namespaces` (namespaces in the new fold seal), `ref_log_keys_listed` and `ref_keys_listed − ref_log_keys_listed` (snapshot and checkpoint keys). Blob and manifest totals are not recorded anywhere (CAS-289.6).",
                    [P.target(INVENTORY_LATEST_SQL, fmt="table", table="cas_gc_log")],
                    {"Namespaces": {"fixed": "blue"}, "Namespaces in seal": {"fixed": "blue"},
                     "Ref-log keys": {"fixed": "blue"}, "Snapshots + checkpoints": {"fixed": "blue"}}, w=8, h=8)
    # blobs
    blob_counters = P.metric_ts("Blobs per 5 minutes: new, deduplicated, body put avoided, adopted, deleted",
                                "`CASBlobHeadMiss` (new content hash uploaded), `CASBlobPutDeduplicated` (hash already present), `CASBlobBodyPutAvoided` (body upload skipped), `CASBlobAdoptTrusted` (the `delete_tmp` repoint re-adopting a part's own blobs, not dedup), `CASBlobDelete` (keys deleted by GC).",
                                {"New": c("CASBlobHeadMiss"), "Deduplicated": c("CASBlobPutDeduplicated"), "Body put avoided": c("CASBlobBodyPutAvoided"),
                                 "Adopted": c("CASBlobAdoptTrusted"), "Deleted": c("CASBlobDelete")})
    blob_events = cas_log_events_ts("Blob events per 5 minutes (cas_log)",
                                    "Blob rows of `cas_log`, by `event_type`: `BlobWrite`, `BlobReuse`, `BlobIntentObserve`, `BlobCondemn`, `BlobDeleteSchedule`, `BlobSpare`, `BlobDelete`, `BlobIntentAdopt`, `BlobIntentDelete`, `BlobHeaderValidate`. The GC's decisions per garbage blob show here as separate rows.", BLOB_EVENTS)
    blob_bytes = P.raw_ts("Blob bytes per 5 minutes: published vs reused",
                          "From `cas_log`: `payload_bytes` of `BlobWrite` rows (uploaded) and of `BlobReuse` rows (reused); a reuse row without a known size adds nothing, so bytes saved by deduplication can be understated.",
                          BLOB_BYTES_SQL, table="cas_log", unit="bytes", interval="5m")
    blob_uploaded = bytes_under_prefix_ts("Bytes uploaded under blobs/ per 5 minutes", "`blob_storage_log` uploads whose key starts with `blobs/`.", "p2 = 'blobs'")
    blob_net = net_ts("Net blobs over the period", "Running sum of `CASBlobHeadMiss − CASBlobDelete` since the start of the range: change, not population (CAS-289.6).",
                      "CASBlobHeadMiss", "CASBlobDelete", "Net blobs")
    blob_dedup = P.metric_ts("Dedup ratio by count (%)", "`CASBlobPutDeduplicated / (CASBlobPutDeduplicated + CASBlobHeadMiss)`; 0.27% on the otel.demo workload.",
                             {"Dedup %": "100 * sum(ProfileEvent_CASBlobPutDeduplicated) / greatest(sum(ProfileEvent_CASBlobPutDeduplicated) + sum(ProfileEvent_CASBlobHeadMiss), 1)"}, unit="percent")
    # manifests
    manifest_counters = P.metric_ts("Manifests per 5 minutes: put, deduplicated, overwritten, deleted, read",
                                    "`CASManifestPut`, `CASManifestPutDeduplicated`, `CASManifestOverwrite`, `CASManifestDelete`, `CASManifestGet` (body reads; part-folder view misses and GC folds read manifests).",
                                    {"Put": c("CASManifestPut"), "Deduplicated": c("CASManifestPutDeduplicated"), "Overwritten": c("CASManifestOverwrite"),
                                     "Deleted": c("CASManifestDelete"), "Read (GET)": c("CASManifestGet")})
    manifest_events = cas_log_events_ts("Manifest events per 5 minutes (cas_log)",
                                        "Manifest and part-ref rows of `cas_log`: `ManifestWrite`, `ManifestRead`, `ManifestActivate`, `ManifestRelease`, `ManifestDelete`, `RefPublish`, `RefRepoint`, `RefMove`, `RefDrop`.", MANIFEST_EVENTS)
    manifest_uploaded = bytes_under_prefix_ts("Bytes uploaded under cas/manifests per 5 minutes", "`blob_storage_log` uploads whose key starts with `cas/manifests`.", "p2 = 'cas' AND p3 = 'manifests'")
    manifest_net = net_ts("Net manifests over the period", "Running sum of `CASManifestPut − CASManifestDelete` since the start of the range: change, not population (CAS-289.6).",
                          "CASManifestPut", "CASManifestDelete", "Net manifests")
    manifest_per_round = gc_finish_ts("Manifests deleted per round", "`manifests_deleted` from the `RoundFinish` row: owner-removed manifest bodies deleted or found absent.",
                                      {"Manifests deleted": "manifests_deleted"})
    # refs
    logs_total = P.raw_ts("Ref-log keys per round (total)", "`ref_log_keys_listed`: `_log` keys under `cas/ns` the round listed. Growth here is the audit F14 balance going wrong.",
                          per_round_total_sql(pm_round("ref_log_keys_listed"), "Ref-log keys"), w=8)
    snaps_total = P.raw_ts("Snapshots and checkpoints per round (total)", "`ref_keys_listed − ref_log_keys_listed`: ref keys that are not log entries.",
                           per_round_total_sql(f"{pm_round('ref_keys_listed')} - {pm_round('ref_log_keys_listed')}", "Snapshots + checkpoints"), w=8)
    lives_total = P.raw_ts("Namespaces in seal per round (total)", "`seal_namespaces`: namespaces recorded in the round's fold seal.",
                           per_round_total_sql(pm_round("seal_namespaces"), "Namespaces in seal"), w=8)
    ref_counters = P.metric_ts("Ref objects per 5 minutes: log keys written, snapshots, checkpoints, deleted",
                               "`CASRootPut` (ref-log keys), `CASRefSnapshotPublishDispatched`, `CASRefCheckpointPublished`, `CASRefCheckpointIdenticalSkip`; `CASRootDelete` counts every root-class key deleted (logs, snapshots and checkpoints together), `CASRefCleanupObjectsDeleted` the ref cleanup's own deletions.",
                               {"Log keys written": c("CASRootPut"), "Snapshots published": c("CASRefSnapshotPublishDispatched"),
                                "Checkpoints published": c("CASRefCheckpointPublished"), "Checkpoint identical skip": c("CASRefCheckpointIdenticalSkip"),
                                "Keys deleted (CASRootDelete)": c("CASRootDelete"), "Ref cleanup deletions": c("CASRefCleanupObjectsDeleted")})
    ref_events = cas_log_events_ts("Ref events per 5 minutes (cas_log)",
                                   "Ref-plane rows of `cas_log`: `PrecommitAdd`, `PrecommitRemove`, `PrecommitSkip`, `NamespaceFoldHold`, `GCStateRebuild`.", REF_EVENTS)
    snapshot_bytes = P.metric_ts("Snapshot bytes per 5 minutes", "`CASRefSnapshotPutBytes`: bytes of ref snapshots written (a byte volume exposed as an event counter).",
                                 {"Snapshot bytes": c("CASRefSnapshotPutBytes")}, unit="bytes")
    ref_uploaded = bytes_under_prefix_ts("Bytes uploaded under cas/ns per 5 minutes", "`blob_storage_log` uploads whose key starts with `cas/ns` (ref logs, snapshots, checkpoints).", "p2 = 'cas' AND p3 = 'ns'")
    ref_net = net_ts("Net ref keys over the period", "Running sum of `CASRootPut − CASRootDelete` since the start of the range.", "CASRootPut", "CASRootDelete", "Net ref keys")
    # namespaces
    ns_total = P.raw_ts("Namespaces per round (total)", "`namespaces_with_ref_objects` in each round: live namespaces that have listed ref objects.",
                        per_round_total_sql(pm_round("namespaces_with_ref_objects"), "Namespaces"), w=8)
    ns_changes = P.raw_ts("Namespaces per round: added, removed, changed",
                          "Added = `namespaces_with_ref_objects` minus the previous round's plus `namespace_removals_folded`; Removed = `namespace_removals_folded`; Changed = `namespaces_with_folded_logs` (namespaces with at least one ref log folded).",
                          NAMESPACES_PER_ROUND_SQL, draw="bars")
    ns_cleanup = P.metric_ts("Namespace cleanup per 5 minutes", "`CASGCNamespaceCleanupLeaks` (must stay at zero) and `CASRefSweepDeferred` / `CASRefSweepRearmed`.",
                             {"Cleanup leaks": c("CASGCNamespaceCleanupLeaks"), "Sweep deferred": c("CASRefSweepDeferred"), "Sweep re-armed": c("CASRefSweepRearmed")})
    # gc state
    seal_bytes = P.raw_ts("GC state: seal bytes per round", "`seal_bytes` written by `WriteFoldSeal`: the size of the round's fold seal, the GC's durable state.",
                          per_round_total_sql(pm_round("seal_bytes"), "Seal bytes"), unit="bytes", w=8)
    gc_state_bytes = P.raw_ts("GC state bytes uploaded per 5 minutes, by sub-prefix",
                              "`blob_storage_log` uploads under `gc/`: `gen` (per-generation fold output), `state`, `hb` (heartbeats), `server-roots`, `maintenance_state`.",
                              GC_STATE_BYTES_SQL, table="blob_storage_log", unit="bytes", stack=True, interval="5m", w=8)
    gc_state_counters = P.metric_ts("GC state objects per 5 minutes: put, retired, deleted",
                                    "`CASGCPut`, `CASGCRetireReplaced`, `CASGCDelete`, `CASGCList`: requests on objects under `gc/`.",
                                    {"Put": c("CASGCPut"), "Retire replaced": c("CASGCRetireReplaced"), "Deleted": c("CASGCDelete"), "Listed": c("CASGCList")})
    uploads_table = P.table("Uploads in range, by object class", "Count, bytes and average object size per class over the selected range, from `blob_storage_log`.",
                            UPLOADS_TABLE_SQL, table="blob_storage_log", w=8)
    return [
        P.row("Objects: blobs", [blob_counters, blob_events, blob_bytes, blob_uploaded, blob_net, blob_dedup]),
        P.row("Objects: manifests", [manifest_counters, manifest_events, manifest_uploaded, manifest_net, manifest_per_round]),
        P.row("Objects: refs", [logs_total, snaps_total, lives_total, ref_counters, ref_events, snapshot_bytes, ref_uploaded, ref_net]),
        P.row("Objects: namespaces", [latest, ns_total, ns_changes, ns_cleanup]),
        P.row("Objects: GC state", [seal_bytes, gc_state_bytes, gc_state_counters, uploads_table]),
    ]


def gc_rows() -> list:
    rounds = P.raw_ts(
        "Rounds per interval, by status and host",
        "Finished rounds per bucket. `Skipped` on a host is normal: only the leader runs the fold. Recurring "
        "`Failed` is not; `Deferred` is a cheap round that found too few changes to fold.",
        f"""SELECT $timeSeries AS t, concat(hostName(), ' ', toString(status)) AS series, count()
FROM clusterAllReplicas('$cluster', system.cas_gc_log)
WHERE {GC_WHERE}
GROUP BY t, series ORDER BY t
{SETTINGS}""", stack=True, draw="bars", interval="30m")
    rounds["fieldConfig"]["overrides"] = P.outcome_color_overrides()
    leader = P.state_timeline(
        "GC leader (1 = this host leads)",
        "`CASGCIsLeader_<disk>` per host. Leadership moves on restart or lease loss; two hosts at 1 at the same time is a "
        "finding (CAS-133 records the leader identity in `gc/state`).",
        f"""SELECT $timeSeries AS t, concat(hostName(), ' ', replaceOne(metric, 'CASGCIsLeader_', '')) AS series, max(value)
FROM clusterAllReplicas('$cluster', system.asynchronous_metric_log)
WHERE hostName() IN ($host) AND metric LIKE 'CASGCIsLeader_%' AND replaceOne(metric, 'CASGCIsLeader_', '') IN ($disk) AND $timeFilter
GROUP BY t, series ORDER BY t
{SETTINGS}""", w=8)
    duration = gc_finish_ts("Round duration by status",
                            "`duration_microseconds` per finished round, all statuses, shown in milliseconds. Phase rows do not sum to it: bookkeeping between phases is untimed.",
                            {"duration": "intDiv(duration_microseconds, 1000)"}, status=None, unit="ms", draw="points")
    last_rounds = P.table(
        "Last 50 rounds",
        "`RoundFinish` rows, newest first, with counts and the error text. `error_code` is the structured twin of `error`.",
        f"""SELECT toUInt64(event_time) * 1000 AS "Time", hostName() AS "Host", round_number AS "Round", toString(trigger) AS "Trigger", toString(status) AS "Status", toString(reason_code) AS "Reason",
       intDiv(duration_microseconds, 1000) AS "ms", blobs_condemned AS "Condemned",
       blobs_scheduled_for_deletion AS "Scheduled", blobs_deleted AS "Deleted", anomalies AS "Anomalies", mounts_fenced AS "Fence-outs",
       error_code AS "Code", error AS "Error"
FROM clusterAllReplicas('$cluster', system.cas_gc_log)
WHERE {GC_WHERE}
ORDER BY event_time DESC LIMIT 50
{SETTINGS}""", table="cas_gc_log")
    stages = gc_finish_ts("Stage flow per round: condemned → scheduled → deleted",
                          "The three stages of blob deletion. Condemned this round, deletion confirmed (scheduled) next round, body deleted the round after; in steady state the three lines track each other with a two-round lag.",
                          {"Condemned": "blobs_condemned", "Scheduled": "blobs_scheduled_for_deletion", "Deleted": "blobs_deleted"})
    outcomes = gc_finish_ts("Retire candidates per round: spared, replaced, absent",
                            "`blobs_spared` (referenced again, left alone), `blobs_replaced` (delete refused: the body has a newer version), `blobs_already_absent` (already gone). A steady non-zero `blobs_replaced` means writers race GC on the same content.",
                            {"Spared": "blobs_spared", "Replaced": "blobs_replaced", "Absent": "blobs_already_absent"})
    manifests = gc_finish_ts("Manifests deleted per round",
                             "`manifests_deleted`: owner-removed manifest bodies deleted or found absent (a batch delete cannot tell the two apart).",
                             {"Manifests": "manifests_deleted"})
    cumulative = P.raw_ts(
        "Cumulative stage differences over the period",
        "Running sums of condemned − scheduled and scheduled − deleted. These are the durable backlog between stages and cannot go negative the way `CASGCPendingReclaim_*` does.",
        f"""SELECT t, sum(cg) OVER (ORDER BY t) AS "Condemned − scheduled", sum(gr) OVER (ORDER BY t) AS "Scheduled − deleted"
FROM (SELECT toUInt64(event_time) * 1000 AS t, toInt64(blobs_condemned) - toInt64(blobs_scheduled_for_deletion) AS cg,
             toInt64(blobs_scheduled_for_deletion) - toInt64(blobs_deleted) AS gr
      FROM clusterAllReplicas('$cluster', system.cas_gc_log)
      WHERE {GC_WHERE} AND status = 'Ok')
ORDER BY t
{SETTINGS}""")
    phases_stack = P.raw_ts(
        "Phase durations per bucket, stacked",
        "`duration_microseconds` of the `PhaseFinish` rows, summed per bucket and phase. A phase that grows across rounds is the one to read in the round log.",
        f"""SELECT $timeSeries AS t, toString(phase) AS phase, sum(duration_microseconds) / 1e6
FROM clusterAllReplicas('$cluster', system.cas_gc_log)
WHERE disk_name IN ($disk) AND hostName() IN ($host) AND event_type = 'PhaseFinish' AND $timeFilter
GROUP BY t, phase ORDER BY t
{SETTINGS}""", unit="s", stack=True, draw="bars", interval="30m", w=12)
    phases_table = P.table(
        "Phases: duration and S3 requests per phase",
        "Per phase over the selected range, from the CAS-semantic counters in each `PhaseFinish` row (`CAS<Class><Verb>`; the raw `S3*` keys miss requests made on pool threads). Requests issued on GC worker pools are still attributed to the phase only partially.",
        f"""SELECT toString(phase) AS "Phase", count() AS "Rounds",
       round(quantile(0.5)(duration_microseconds) / 1e6, 2) AS "p50 s", round(quantile(0.99)(duration_microseconds) / 1e6, 2) AS "p99 s",
       sum({cas_verb_sum('List')}) AS "LIST", sum({cas_verb_sum('Get')}) AS "GET", sum({cas_verb_sum('Head')}) AS "HEAD",
       sum({cas_verb_sum('Put')}) AS "PUT", sum(ProfileEvents['CASBulkDeleteRequests']) AS "DELETE requests", sum({cas_verb_sum('Delete')}) AS "Keys deleted"
FROM clusterAllReplicas('$cluster', system.cas_gc_log)
WHERE disk_name IN ($disk) AND hostName() IN ($host) AND event_type = 'PhaseFinish' AND $timeFilter
GROUP BY phase ORDER BY "p99 s" DESC
{SETTINGS}""", table="cas_gc_log", w=12)
    cost = gc_finish_ts("S3 requests per round, by verb",
                        "CAS-semantic counters from the `RoundFinish` row's `ProfileEvents` (`CAS<Class><Verb>` summed per verb; the raw `S3*` keys miss requests made on pool threads). A GC round is ~55–100x the S3 cost of one insert on otel.demo, driven by GET and HEAD verification, not PUT.",
                        {"PUT": cas_verb_sum("Put"), "GET": cas_verb_sum("Get"), "HEAD": cas_verb_sum("Head"),
                         "LIST": cas_verb_sum("List"), "DELETE requests": "ProfileEvents['CASBulkDeleteRequests']"}, unit="short")
    per_object = gc_finish_ts("S3 requests per deleted object",
                              "PUT + GET + HEAD + LIST + DELETE requests of a round divided by blobs condemned + scheduled + deleted.",
                              {"Requests per item": f"({cas_verb_sum('Put')} + {cas_verb_sum('Get')} + {cas_verb_sum('Head')} + {cas_verb_sum('List')} + ProfileEvents['CASBulkDeleteRequests']) / greatest(blobs_condemned + blobs_scheduled_for_deletion + blobs_deleted, 1)"})
    enumeration = P.metric_ts("Enumeration pages and bulk deletes per second",
                              "`CASGCEnumerationPages` (LIST pages the fold walked) and `CASBulkDeleteRequests`.",
                              {"Enumeration pages": r("CASGCEnumerationPages"), "Bulk delete requests": r("CASBulkDeleteRequests")}, unit="reqps")
    readahead = P.metric_ts("Fold read-ahead: hit, miss, wasted per second",
                            "`CASGCReadAhead*`: read-ahead efficiency of the fold. Wasted above miss means the prefetch window is too wide.",
                            {"Hit": r("CASGCReadAheadHit"), "Miss": r("CASGCReadAheadMiss"), "Wasted": r("CASGCReadAheadWasted")}, unit="reqps", stack=True)
    memory = P.metric_ts("Memory tracking per host",
                         "`CurrentMetric_MemoryTracking`. The ~1.2 GiB saw-tooth per round on otel.demo is the fold's working set (audit F19).",
                         {"Memory": g("MemoryTracking")}, unit="bytes", by_host=True)
    reflog = P.metric_ts("Ref-log keys written vs cleaned per second",
                         "`CASRootPut` against `CASRefCleanupObjectsDeleted`: the audit F14 balance. Written staying above cleaned means the `_log` population grows.",
                         {"Written (CASRootPut)": r("CASRootPut"), "Cleaned (CASRefCleanupObjectsDeleted)": r("CASRefCleanupObjectsDeleted")}, unit="reqps")
    sweeps = P.metric_ts("Ref sweeps deferred / re-armed, stale precommits reclaimed",
                         "`CASRefSweepDeferred`, `CASRefSweepRearmed`, `CASRefStalePrecommitsReclaimed` per 5-minute bucket.",
                         {"Sweep deferred": c("CASRefSweepDeferred"), "Sweep re-armed": c("CASRefSweepRearmed"), "Stale precommits reclaimed": c("CASRefStalePrecommitsReclaimed")})
    anomalies = gc_finish_ts("Anomalies per round", "`anomalies`: fold clamps surfaced and survived. Steady > 0 across rounds warrants reading the round log.",
                             {"Anomalies": "anomalies"}, status=None, draw="bars")
    counters = P.metric_ts("GC anomaly counters per 5 minutes",
                           "`CASGCUnmatchedRemoveDeltas` (benign per-key no-op when occasional), `CASGCCondemnMarkerUnconfirmedCarry`, `CASGCMetaWriteAnomaly`, `CASGCHeartbeatFenceOuts`, `CASGCStuckRemovals`, `CASGCNamespaceCleanupLeaks`. All but the first must stay at zero.",
                           {"Unmatched remove deltas": c("CASGCUnmatchedRemoveDeltas"), "Condemn marker unconfirmed carry": c("CASGCCondemnMarkerUnconfirmedCarry"),
                            "Meta write anomaly": c("CASGCMetaWriteAnomaly"), "Heartbeat fence-outs": c("CASGCHeartbeatFenceOuts"),
                            "Stuck removals": c("CASGCStuckRemovals"), "Namespace cleanup leaks": c("CASGCNamespaceCleanupLeaks")})
    anomaly_table = P.table("Fold holds and fence-outs from cas_log",
                            "`NamespaceFoldHold` and `MountFence` rows with their reason and error.",
                            f"""SELECT toUInt64(event_time) * 1000 AS "Time", hostName() AS "Host", toString(event_type) AS "Event", namespace AS "Namespace", round_number AS "Round", toString(status) AS "Status", toString(reason) AS "Reason", error AS "Detail"
FROM clusterAllReplicas('$cluster', system.cas_log)
WHERE disk_name IN ($disk) AND hostName() IN ($host) AND event_type IN ('NamespaceFoldHold', 'MountFence') AND $timeFilter
ORDER BY event_time DESC LIMIT 200
{SETTINGS}""")
    return [
        P.row("GC: rounds", [rounds, leader, duration, last_rounds]),
        P.row("GC: stage flow", [stages, outcomes, manifests, cumulative]),
        P.row("GC: phases", [phases_stack, phases_table]),
        P.row("GC: round cost", [cost, per_object, enumeration, readahead, memory]),
        P.row("GC: ref-log cleanup", [reflog, sweeps]),
        P.row("GC: anomalies", [anomalies, counters, anomaly_table]),
    ]


def writes_rows() -> list:
    mounts = P.table(
        "Mounts now",
        "Live view from `system.cas_mounts`: one row per mount slot of the pool, including other hosts' slots (one store listing per query, hence the 5-minute refresh). `State` is the slot as the store holds it.",
        f"""SELECT hostName() AS "Host", disk_name AS "Disk", hostname AS "Slot owner", state AS "State",
       dateDiff('second', now(), lease_expiration_time) AS "Expires in (s)", writer_epoch AS "Epoch",
       renewal_sequence_number AS "Renewals", is_fenced AS "Fenced"
FROM clusterAllReplicas('$cluster', system.cas_mounts)
WHERE disk_name IN ($disk)
ORDER BY "Host", "Disk", "Slot owner"
{SETTINGS}""", table="cas_mounts", interval="5m")
    disks = P.table(
        "Disks now",
        "Live view from `system.cas_disks` and `system.cas_gc`: this host's own state of each disk, with no store request. `State` and `Reason` say whether the disk serves requests and why not. `GC leader` is 1 if the host held the GC lease at its last round.",
        f"""SELECT hostName() AS "Host", disk_name AS "Disk", state AS "State", reason_code AS "Reason", state_detail AS "Detail",
       writer_epoch AS "Epoch", namespaces_wedged AS "Wedged lanes", is_leader AS "GC leader"
FROM clusterAllReplicas('$cluster', view(
    SELECT d.disk_name AS disk_name, d.state AS state, d.reason_code AS reason_code, d.state_detail AS state_detail,
           d.writer_epoch AS writer_epoch, d.namespaces_wedged AS namespaces_wedged, g.is_leader AS is_leader
    FROM system.cas_disks AS d LEFT JOIN system.cas_gc AS g ON d.disk_name = g.disk_name))
WHERE disk_name IN ($disk)
ORDER BY "Host", "Disk"
{SETTINGS}""", table="cas_disks", interval="5m")
    renewals = P.metric_ts("Lease renewals per second",
                           "`CASMountRenewal*`: physical attempts, retries after the first PUT, resolved by an exact GET, recovered after retry, stopped by the external deadline.",
                           {"Attempts": r("CASMountRenewalAttempts"), "Retries": r("CASMountRenewalRetries"), "Resolved": r("CASMountRenewalResolved"),
                            "Recovered": r("CASMountRenewalRecovered"), "Deadline exceeded": r("CASMountRenewalDeadlineExceeded")}, unit="ops")
    remounts = P.metric_ts("Lease lost and remounts per 5 minutes",
                           "`CASMountLeaseLost` (once per Live → TransientNotLive generation) and whole-chain remount attempts / successes / failures.",
                           {"Lease lost": c("CASMountLeaseLost"), "Remount attempts": c("CASRemountAttempts"), "Remount succeeded": c("CASRemountSucceeded"), "Remount failed": c("CASRemountFailed")})
    lease_events = P.table("Renewal and remount events",
                           "`MountLeaseRenew` (only renewals that needed a retry or ended without the lease) and `MountRemount` rows from `cas_log`, with `reason_code`, `attempts` and `duration_microseconds`.",
                           f"""SELECT toUInt64(event_time) * 1000 AS "Time", hostName() AS "Host", toString(event_type) AS "Event", toString(status) AS "Status",
       toString(reason_code) AS "Reason code", attempts AS "Attempts", intDiv(duration_microseconds, 1000) AS "Elapsed ms",
       error AS "Error", reason AS "Reason"
FROM clusterAllReplicas('$cluster', system.cas_log)
WHERE disk_name IN ($disk) AND hostName() IN ($host) AND event_type IN ('MountLeaseRenew', 'MountRemount') AND $timeFilter
ORDER BY event_time DESC LIMIT 200
{SETTINGS}""")
    cond = P.metric_ts("Conditional writes per second",
                       "`CASConditionalWrite*`. Unresolved = response lost, resolved by a read; DefiniteFailure = the backend said no; FenceLostPostWrite = the write landed after the lease was gone.",
                       {"Attempts": r("CASConditionalWriteAttempts"), "Committed": r("CASConditionalWriteCommitted"), "Unresolved": r("CASConditionalWriteUnresolved"),
                        "Definite failure": r("CASConditionalWriteDefiniteFailure"), "Fence lost post-write": r("CASConditionalWriteFenceLostPostWrite")}, unit="ops")
    requests = P.metric_ts("Request outcomes per second",
                           "`CASRequest*`: reissues (retries), conflict pauses (409 on one key), resolve reads, gave up, refused, first-attempt fuse.",
                           {"Reissue": r("CASRequestReissue"), "Conflict pause": r("CASRequestConflictPause"), "Resolve read": r("CASRequestResolveRead"),
                            "Gave up": r("CASRequestGaveUp"), "Refused": r("CASRequestRefused"), "First-attempt fuse": r("CASRequestFirstAttemptFuse")}, unit="ops")
    conflicts = P.metric_ts("Compare-and-swap conflicts per second, by object class",
                            "`CAS<Class>CompareSwapConflict`. Root conflicts equal `CASRequestConflictPause` on otel.demo: replicas racing on `_ckpt`.",
                            {"Blob": r("CASBlobCompareSwapConflict"), "Manifest": r("CASManifestCompareSwapConflict"), "Root": r("CASRootCompareSwapConflict"),
                             "GC": r("CASGCCompareSwapConflict"), "Other": r("CASOtherCompareSwapConflict")}, unit="ops")
    lane_wait = P.metric_ts("Ref-lane wait per mutation (ms)",
                            "`CASRefQueueWaitMicroseconds / CASRefBatchedMutations` per 5-minute bucket. Read as a rate over minutes: a single second can sum hundreds of mutations finishing together (audit F25).",
                            {"Wait per mutation": "sum(ProfileEvent_CASRefQueueWaitMicroseconds) / greatest(sum(ProfileEvent_CASRefBatchedMutations), 1) / 1000"}, unit="ms")
    batching = P.metric_ts("Mutations per flush and flushes per second",
                           "`CASRefBatchedMutations / CASRefBatchFlushes` (3.1 in steady state, up to 34 in a removal burst) and `CASRefBatchFlushes` per second (≤ 5, the lane's bound).",
                           {"Mutations per flush": "sum(ProfileEvent_CASRefBatchedMutations) / greatest(sum(ProfileEvent_CASRefBatchFlushes), 1)",
                            "Flushes per second": r("CASRefBatchFlushes"), "Scope cuts per second": r("CASRefBatchScopeCuts")})
    lane_health = P.metric_ts("Ref-lane health counters per 5 minutes",
                              "`CASRefAppendWedged`, `CASRefNeedsRecovery` (must be zero), `CASRefAppendSealRejected` (occasional is the protocol working), `CASRefAppendUnwedged`, `CASRefAppendDefiniteFailure`.",
                              {"Wedged": c("CASRefAppendWedged"), "Needs recovery": c("CASRefNeedsRecovery"), "Seal rejected": c("CASRefAppendSealRejected"),
                               "Unwedged": c("CASRefAppendUnwedged"), "Definite failure": c("CASRefAppendDefiniteFailure")})
    checkpoints = P.metric_ts("Checkpoints and snapshots per 5 minutes",
                              "`CASRefCheckpoint*` and `CASRefSnapshotPublish*`. `IdenticalSkip` means the `_ckpt` overwrite was avoided (audit F5).",
                              {"Checkpoint published": c("CASRefCheckpointPublished"), "Checkpoint identical skip": c("CASRefCheckpointIdenticalSkip"),
                               "Checkpoint not advanced": c("CASRefCheckpointNotAdvanced"), "Snapshot publish dispatched": c("CASRefSnapshotPublishDispatched"),
                               "Snapshot publish backoff": c("CASRefSnapshotPublishBackoff")})
    hotkey = P.metric_ts("Hot-key lane",
                         "`CASHotKey*`: never engaged on otel.demo in a week. Wait per start in ms, plus cache starts, read starts and verdicts re-read.",
                         {"Wait per start (ms)": "sum(ProfileEvent_CASHotKeyQueueWaitMicroseconds) / greatest(sum(ProfileEvent_CASHotKeyCacheStarts) + sum(ProfileEvent_CASHotKeyReadStarts), 1) / 1000",
                          "Cache starts": c("CASHotKeyCacheStarts"), "Read starts": c("CASHotKeyReadStarts"), "Verdicts re-read": c("CASHotKeyCacheVerdictsReread")})
    blobs = P.metric_ts("Blob publications per second",
                        "`CASBlobHeadMiss` = new blobs; `CASBlobPutDeduplicated` = content already present; `CASBlobBodyPutAvoided` = body upload skipped; `CASBlobAdoptTrusted` counts the `delete_tmp` repoint re-adopting a part's own blobs, not dedup (audit F2).",
                        {"New (HeadMiss)": r("CASBlobHeadMiss"), "Deduplicated": r("CASBlobPutDeduplicated"), "Body put avoided": r("CASBlobBodyPutAvoided"), "Adopt trusted": r("CASBlobAdoptTrusted")}, unit="ops")
    dedup = P.metric_ts("Dedup ratio (%)", "`PutDeduplicated / (PutDeduplicated + HeadMiss)`. 0.27% on the otel.demo workload.",
                        {"Dedup %": "100 * sum(ProfileEvent_CASBlobPutDeduplicated) / greatest(sum(ProfileEvent_CASBlobPutDeduplicated) + sum(ProfileEvent_CASBlobHeadMiss), 1)"}, unit="percent")
    upload_pool = P.metric_ts("Blob upload pool: threads active and scheduled",
                              "`CurrentMetric_CASBlobUploadPoolThreadsActive` / `Scheduled` (max per bucket). Scheduled far above active means uploads queue behind the pool.",
                              {"Active": g("CASBlobUploadPoolThreadsActive"), "Scheduled": g("CASBlobUploadPoolThreadsScheduled"), "Threads": g("CASBlobUploadPoolThreads")})
    fanout = P.metric_ts("Upload fan-out per second", "`CASBlobUploadFanoutBatches` and `CASBlobUploadFanoutTasks`.",
                         {"Batches": r("CASBlobUploadFanoutBatches"), "Tasks": r("CASBlobUploadFanoutTasks")}, unit="ops")
    pfv = P.metric_ts("Part-folder view cache per second",
                      "`CASPartFolderView*`: hits, misses (rebuild from manifests), invalidations, validation mismatches, oversized bypasses. Misses cost ~3 manifest GETs per merge (audit F9).",
                      {"Hits": r("CASPartFolderViewHits"), "Misses": r("CASPartFolderViewMisses"), "Invalidations": r("CASPartFolderViewInvalidations"),
                       "Validation mismatches": r("CASPartFolderViewValidationMismatches"), "Oversized bypasses": r("CASPartFolderViewOversizedBypasses")}, unit="ops")
    pfv_ratio = P.metric_ts("Part-folder view hit ratio (%)", "`Hits / (Hits + Misses)` per 5-minute bucket.",
                            {"Hit %": "100 * sum(ProfileEvent_CASPartFolderViewHits) / greatest(sum(ProfileEvent_CASPartFolderViewHits) + sum(ProfileEvent_CASPartFolderViewMisses), 1)"}, unit="percent")
    pfv_size = P.metric_ts("Part-folder view cache size", "`CASPartFolderCacheBytes` (max per bucket).", {"Bytes": g("CASPartFolderCacheBytes")}, unit="bytes")
    decode = P.metric_ts("Manifest decode cache bytes vs 128 MiB default cap",
                         "`CASManifestDecodeCacheBytes` sat at its cap all week on otel.demo with 1.9–3.3k entries; part-folder rebuilds partly come from decode-cache eviction (audit F25).",
                         {"Bytes": g("CASManifestDecodeCacheBytes"), "Default cap": "134217728"}, unit="bytes")
    cache_entries = P.metric_ts("Cache entries", "`CASManifestDecodeCacheEntries`, `CASPartFolderCacheEntries`, `CASHotKeyCacheEntries`.",
                                {"Manifest decode": g("CASManifestDecodeCacheEntries"), "Part-folder view": g("CASPartFolderCacheEntries"), "Hot-key": g("CASHotKeyCacheEntries")})
    evictions = P.metric_ts("Ref-table evictions and manifest GETs for the part-folder view per second", "`CASRefTableEvictions`, `CASPartFolderManifestGets`.",
                            {"Ref-table evictions": r("CASRefTableEvictions"), "Part-folder manifest GETs": r("CASPartFolderManifestGets")}, unit="ops")
    relink = P.metric_ts("Relink-confirm refusals per 5 minutes, by reason",
                         "`CASRelinkConfirmRefused*` on the receiving replica of a fetch. Zero on otel.demo in a week.",
                         {"Ref mutation in flight": c("CASRelinkConfirmRefusedRefMutationInFlight"), "Lane wedged": c("CASRelinkConfirmRefusedLaneWedged"),
                          "Lane broken": c("CASRelinkConfirmRefusedLaneBroken"), "State lock busy": c("CASRelinkConfirmRefusedStateLockBusy"),
                          "Mount cannot speak": c("CASRelinkConfirmRefusedMountCannotSpeak")})
    return [
        P.row("Writes: mounts now", [mounts, disks]),
        P.row("Writes: lease", [renewals, remounts, lease_events]),
        P.row("Writes: conditional writes", [cond, requests, conflicts]),
        P.row("Writes: ref lane", [lane_wait, batching, lane_health, checkpoints, hotkey]),
        P.row("Writes: blobs and dedup", [blobs, dedup, upload_pool, fanout]),
        P.row("Writes: caches", [pfv, pfv_ratio, pfv_size, decode, cache_entries, evictions]),
        P.row("Writes: replication", [relink]),
    ]


PRICE_VARIABLES = [
    P.constant("price_put_per_1000", "0.005", "PUT/LIST price per 1000 (USD)"),
    P.constant("price_get_per_1000", "0.0004", "GET/HEAD price per 1000 (USD)"),
]

def _class_verb_series(verb: str) -> dict:
    return {cls: r(f"CAS{cls}{verb}") for cls in S3_CLASSES if _has(cls, verb)}


def s3_rows() -> list:
    verbs = P.metric_ts("S3 requests per second, by verb",
                        "`S3PutObject`, `S3GetObject`, `S3HeadObject`, `S3ListObjects`, `S3DeleteObjects` (one DELETE request may carry many keys).",
                        {"PUT": r("S3PutObject"), "GET": r("S3GetObject"), "HEAD": r("S3HeadObject"), "LIST": r("S3ListObjects"), "DELETE": r("S3DeleteObjects")}, unit="reqps", stack=True, w=12)
    per_host = P.metric_ts("S3 requests per second, per host", "Sum of the five verbs per host.",
                           {"Requests": "(sum(ProfileEvent_S3PutObject) + sum(ProfileEvent_S3GetObject) + sum(ProfileEvent_S3HeadObject) + sum(ProfileEvent_S3ListObjects) + sum(ProfileEvent_S3DeleteObjects)) / $interval"},
                           unit="reqps", by_host=True, w=12)
    put_by_class = P.metric_ts("PUT per second by object class",
                               "`CAS<Class>Put`: which subsystem writes. Blob = data, Manifest = part descriptions, Root = ref-log keys, GC = collector state, Meta = `.meta` sidecars, Other = everything else.",
                               _class_verb_series("Put"), unit="reqps", stack=True)
    get_by_class = P.metric_ts("GET per second by object class", "`CAS<Class>Get` (bodies); streams are counted separately in `CAS<Class>GetStream`.", _class_verb_series("Get"), unit="reqps", stack=True)
    head_by_class = P.metric_ts("HEAD per second by object class", "`CAS<Class>Head`. Blob HEAD is the writer's HEAD-before-PUT; its misses are new blobs, not errors.", _class_verb_series("Head"), unit="reqps", stack=True)
    list_by_class = P.metric_ts("LIST per second by object class", "`CAS<Class>List`. `CASRootList` at a constant 155 per 10 minutes on otel.demo is `clearOldTemporaryDirectories` (audit F16).", _class_verb_series("List"), unit="reqps", stack=True)
    delete_by_class = P.metric_ts("DELETE per second by object class", "`CAS<Class>Delete`.", _class_verb_series("Delete"), unit="reqps", stack=True)
    gc_total = " + ".join(f"sum(ProfileEvent_CASGC{v})" for v in VERBS)
    all_total = " + ".join(f"sum(ProfileEvent_CAS{cls}{v})" for cls in S3_CLASSES for v in VERBS if _has(cls, v))
    gc_share = P.metric_ts("GC-state objects' share of CAS requests (%)",
                           "`CASGC*` verbs (objects under `gc/`) over all `CAS<Class>*` verbs, per 5-minute bucket. This is not the collector's share of traffic: its blob HEADs, manifest GETs and ref-log reads are counted under their object class; see GC: round cost for the collector's own requests.",
                           {"GC %": f"100 * ({gc_total}) / greatest({all_total}, 1)"}, unit="percent")
    cost = P.metric_ts("Estimated cost per day (USD)",
                       "Requests × price per 1000, scaled to a day. Prices are the dashboard variables (AWS S3 Standard us-east-1 defaults); DELETE is free.",
                       {"PUT + LIST": "(sum(ProfileEvent_S3PutObject) + sum(ProfileEvent_S3ListObjects)) / 1000 * $price_put_per_1000 * 86400 / $interval",
                        "GET + HEAD": "(sum(ProfileEvent_S3GetObject) + sum(ProfileEvent_S3HeadObject)) / 1000 * $price_get_per_1000 * 86400 / $interval"},
                       unit="currencyUSD", stack=True, w=12)
    throttling = P.metric_ts("Throttling per second",
                             "`S3ReadRequestsThrottling`, `S3WriteRequestsThrottling`: 429/503 answers. 537 in a week on otel.demo, mostly at restarts; the rest coincides with GC LIST bursts (audit F26).",
                             {"Read": r("S3ReadRequestsThrottling"), "Write": r("S3WriteRequestsThrottling")}, unit="reqps", w=12)
    write_errors = P.metric_ts("S3 write request errors per second (see description)",
                               "`S3WriteRequestsErrors` mixes HTTP 412 (conditional-write collisions, benign), 409 (concurrent conditional PUTs on one key, benign), 503 (throttling) and 500. Only the last two are errors; there is no counter for them alone (CAS-299). `S3ReadRequestsErrors` is not shown: on a CAS disk it equals `CASBlobHeadMiss`.",
                               {"Write errors (all statuses)": r("S3WriteRequestsErrors"), "Connect failure hints": r("CASRequestConnectFailureHint")}, unit="reqps", w=12)
    blob_errors = P.table("Errors from blob_storage_log",
                          "`error` text per event type, grouped, over the selected range. `PreconditionFailed` (412) and `ConditionalRequestConflict` (409) are the storage's expected answers to concurrent writes of one object, not failures.",
                          f"""SELECT toString(event_type) AS "Event", error_code AS "Code", substring(error, 1, 160) AS "Error", count() AS "Count", toUInt64(max(event_time)) * 1000 AS "Last"
FROM clusterAllReplicas('$cluster', system.blob_storage_log)
WHERE disk_name IN ($disk) AND hostName() IN ($host) AND error != '' AND $timeFilter
GROUP BY "Event", "Code", "Error" ORDER BY "Count" DESC LIMIT 50
{SETTINGS}""", table="blob_storage_log", w=12)
    per_query = P.table("S3 requests per query kind",
                        "From `query_log`: average PUT / GET / HEAD / LIST per finished query, by `query_kind`. Background merges are not here (see the next table).",
                        f"""SELECT query_kind AS "Kind", count() AS "Queries",
       round(sum(ProfileEvents['S3PutObject']) / count(), 2) AS "PUT/query", round(sum(ProfileEvents['S3GetObject']) / count(), 2) AS "GET/query",
       round(sum(ProfileEvents['S3HeadObject']) / count(), 2) AS "HEAD/query", round(sum(ProfileEvents['S3ListObjects']) / count(), 2) AS "LIST/query"
FROM clusterAllReplicas('$cluster', system.query_log)
WHERE hostName() IN ($host) AND type != 'QueryStart' AND $timeFilter
GROUP BY query_kind ORDER BY "Queries" DESC
{SETTINGS}""", table="query_log", w=12)
    per_part = P.table("S3 requests per part event",
                       "From `part_log`: average per `MergeParts`, `MutatePart`, `DownloadPart`, `RemovePart`. `NewPart` rows repeat the INSERT's own ProfileEvents and are excluded; merge PUTs are counted at the S3 call site and show in the class panels, not here.",
                       f"""SELECT toString(event_type) AS "Event", count() AS "Parts",
       round(sum(ProfileEvents['S3PutObject']) / count(), 2) AS "PUT/part", round(sum(ProfileEvents['S3GetObject']) / count(), 2) AS "GET/part",
       round(sum(ProfileEvents['S3HeadObject']) / count(), 2) AS "HEAD/part", round(avg(duration_ms)) AS "avg ms"
FROM clusterAllReplicas('$cluster', system.part_log)
WHERE hostName() IN ($host) AND event_type != 'NewPart' AND $timeFilter
GROUP BY event_type ORDER BY "Parts" DESC
{SETTINGS}""", table="part_log", w=12)
    per_round = P.table("S3 requests per GC round", "From `cas_gc_log` `RoundFinish` rows with status `Ok`: averages per round over the range, from the CAS-semantic counters (`CAS<Class><Verb>`).",
                        f"""SELECT count() AS "Rounds", round(avg({cas_verb_sum('Put')})) AS "PUT/round", round(avg({cas_verb_sum('Get')})) AS "GET/round",
       round(avg({cas_verb_sum('Head')})) AS "HEAD/round", round(avg({cas_verb_sum('List')})) AS "LIST/round", round(avg(ProfileEvents['CASBulkDeleteRequests'])) AS "DELETE requests/round",
       round(avg(duration_microseconds) / 1000) AS "avg ms"
FROM clusterAllReplicas('$cluster', system.cas_gc_log)
WHERE {GC_WHERE} AND status = 'Ok'
{SETTINGS}""", table="cas_gc_log", w=24, h=4)
    latency = P.metric_ts("Average S3 request time (ms)", "`S3ReadMicroseconds / S3ReadRequestsCount` and the write pair, per 5-minute bucket.",
                          {"Read": "sum(ProfileEvent_S3ReadMicroseconds) / greatest(sum(ProfileEvent_S3ReadRequestsCount), 1) / 1000",
                           "Write": "sum(ProfileEvent_S3WriteMicroseconds) / greatest(sum(ProfileEvent_S3WriteRequestsCount), 1) / 1000"}, unit="ms", w=12)
    connections = P.metric_ts("New S3 connections per second", "`DiskConnectionsCreated`: one new TLS connection per ~98 requests on otel.demo (audit F27, unexplored).",
                              {"Connections created": r("DiskConnectionsCreated")}, unit="ops", w=12)
    return [
        P.row("S3: by verb", [verbs, per_host]),
        P.row("S3: who makes requests", [put_by_class, get_by_class, head_by_class, list_by_class, delete_by_class, gc_share]),
        P.row("S3: cost estimate", [cost]),
        P.row("S3: errors and throttling", [throttling, write_errors, blob_errors]),
        P.row("S3: cost per unit", [per_query, per_part, per_round]),
        P.row("S3: latency", [latency, connections]),
    ]


COUNTERS_SQL = f"""SELECT name AS "Counter",
       sumIf(value, name LIKE 'ProfileEvent_%') AS "Events in range",
       round(sumIf(value, name LIKE 'ProfileEvent_%') / greatest(dateDiff('hour', min(t), max(t)), 1)) AS "Events per hour",
       maxIf(value, name LIKE 'CurrentMetric_%') AS "Gauge max in range"
FROM (
    SELECT t, tupleElement(nv, 1) AS name, tupleElement(nv, 2) AS value
    FROM (
        SELECT event_time AS t, arrayJoin(arrayZip(names, values)) AS nv
        FROM (
            SELECT event_time,
                   (SELECT groupArray(name) FROM (SELECT name FROM system.columns WHERE database = 'system' AND table = 'metric_log'
                                                  AND (name LIKE 'ProfileEvent_CAS%' OR name LIKE 'CurrentMetric_CAS%') ORDER BY position)) AS names,
                   [COLUMNS('^(ProfileEvent|CurrentMetric)_CAS') APPLY toUInt64] AS values
            FROM clusterAllReplicas('$cluster', system.metric_log)
            WHERE hostName() IN ($host) AND $timeFilter
        )
    )
)
GROUP BY name HAVING sum(value) > 0
ORDER BY "Events in range" DESC, "Gauge max in range" DESC
{SETTINGS}"""


def counters_row() -> dict:
    return P.row(COUNTERS_ROW, [P.table(
        COUNTERS_ROW,
        "Every `ProfileEvent_CAS*` (summed) and `CurrentMetric_CAS*` (max) column of `metric_log` that was above zero in the range, largest first. New counters appear here without a panel. 99 of 184 never moved in a week on otel.demo.",
        COUNTERS_SQL, table="metric_log", h=16)])


def build() -> dict:
    rows = gc_rows() + object_rows() + writes_rows() + s3_rows() + [counters_row()]
    return P.dashboard(
        "cas-drilldown", "CAS / Drilldown",
        "Content-addressed (CAS) storage internals for support engineers and CAS developers: garbage-collection rounds, "
        "stages and phases; the write path, ref lanes and mount leases; S3 requests by object class. Rows are collapsed; "
        "open the one the Overview pointed at.",
        rows, tags=["cas", "clickhouse"],
        links=[{"title": "CAS / Overview", "type": "link", "url": OVERVIEW_LINK["url"], "keepTime": True, "includeVars": True, "icon": "dashboard"}],
        extra_variables=PRICE_VARIABLES)
