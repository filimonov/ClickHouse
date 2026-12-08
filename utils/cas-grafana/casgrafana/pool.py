"""Drilldown rows for the pool statistics and the `fsck` metrics of a CAS disk (asynchronous metrics `<name>_<disk>`)."""
from . import panels as P
from .panels import SETTINGS

DISK_OF_METRIC = "replaceRegexpOne(metric, '^CAS[A-Za-z]+_', '')"


def _where(metrics: list) -> str:
    starts = " OR ".join(f"startsWith(metric, '{name}_')" for name in metrics)
    return f"hostName() IN ($host) AND ({starts}) AND {DISK_OF_METRIC} IN ($disk) AND $timeFilter"


def _label_expr(series: dict) -> str:
    if len(series) == 1:
        return f"'{next(iter(series.values()))}'"
    arms = ", ".join(f"startsWith(metric, '{name}_'), '{label}'" for name, label in series.items())
    return f"multiIf({arms}, '')"


def pool_ts(title, desc, series: dict, *, unit="short", stack=False, per_host=False, w=8) -> dict:
    """Series of asynchronous metrics `name -> label`, one line per disk (and per host when `per_host`).

    The numbers are the same on every server of a pool, so by default the hosts are folded with `max`.
    A metric that is absent for a bucket gives no point, never a zero.
    """
    parts = (["hostName()"] if per_host else []) + [DISK_OF_METRIC] + ([_label_expr(series)] if len(series) > 1 else [])
    series_expr = parts[0] if len(parts) == 1 else "concat(" + ", ' ', ".join(parts) + ")"
    sql = f"""SELECT $timeSeries AS t, {series_expr} AS series, max(value)
FROM clusterAllReplicas('$cluster', system.asynchronous_metric_log)
WHERE {_where(list(series))}
GROUP BY t, series ORDER BY t
{SETTINGS}"""
    return P.raw_ts(title, desc, sql, unit=unit, stack=stack, interval="5m", w=w, table="asynchronous_metric_log")


def dedup_ratio_ts() -> dict:
    sql = f"""SELECT t, disk, if(blobs = 0, NULL, refs / blobs) AS "Deduplication by count"
FROM (SELECT $timeSeries AS t, {DISK_OF_METRIC} AS disk,
             maxIf(value, startsWith(metric, 'CASBlobReferences_')) AS refs,
             maxIf(value, startsWith(metric, 'CASBlobsReferenced_')) AS blobs
      FROM clusterAllReplicas('$cluster', system.asynchronous_metric_log)
      WHERE {_where(["CASBlobReferences", "CASBlobsReferenced"])}
      GROUP BY t, disk)
ORDER BY t
{SETTINGS}"""
    return P.raw_ts(
        "Deduplication by count: references per referenced blob",
        "`CASBlobReferences` divided by `CASBlobsReferenced`. 1 means no blob is referenced twice. No point while either is absent or no blob is referenced. "
        "Bytes after deduplication come from the `fsck` row.",
        sql, interval="5m", w=8, table="asynchronous_metric_log")


def fsck_status_timeline() -> dict:
    sql = f"""SELECT $timeSeries AS t, concat(hostName(), ' ', {DISK_OF_METRIC}) AS series, max(value)
FROM clusterAllReplicas('$cluster', system.asynchronous_metric_log)
WHERE {_where(["CASFsckStatus"])}
GROUP BY t, series ORDER BY t
{SETTINGS}"""
    panel = P.state_timeline(
        "fsck: status of the last scan",
        "`CASFsckStatus` per host: `status` of the last `SYSTEM CAS FSCK` that the host ran on the disk. "
        "`Failed` is a hard finding or a partial scan: `first_failure_reason` of the statement says which. Grey while the host has run none since it started.",
        sql, w=8)
    names = {"1": ("Ok", "green"), "5": ("Failed", "red")}
    panel["fieldConfig"]["defaults"]["mappings"] = [{"type": "value", "options": {
        value: {"text": text, "color": color, "index": int(value)} for value, (text, color) in names.items()}}]
    return panel


def pool_rows() -> list:
    namespaces = pool_ts(
        "Namespaces by state",
        "`CASNamespacesLive`, `CASNamespacesCreating` and `CASNamespacesRemoving` at the last adopted GC fold, stacked. "
        "Hosts of a pool show the same values; the highest is plotted.",
        {"CASNamespacesLive": "Live", "CASNamespacesCreating": "Creating", "CASNamespacesRemoving": "Removing"}, stack=True)
    namespaces_stuck = pool_ts(
        "Namespaces stuck removing and held",
        "`CASNamespacesStuckRemoving`: in `Removing` for more rounds than `gc_stuck_removal_rounds`. `CASNamespacesHeld`: the fold did not read their reference log to its end.",
        {"CASNamespacesStuckRemoving": "Stuck removing", "CASNamespacesHeld": "Held"})
    roots = pool_ts(
        "Server roots: live and fenced",
        "`CASServerRootsLive` and `CASServerRootsFenced`. A dead mount counts as live until GC has observed it long enough, notably after a change of leader.",
        {"CASServerRootsLive": "Live", "CASServerRootsFenced": "Fenced"})
    ref_log = pool_ts(
        "Reference log objects",
        "`CASRefLogObjects`: reference log objects the last fold listed and had not yet deleted.",
        {"CASRefLogObjects": "Ref log objects"})
    backlog_blobs = pool_ts(
        "Deletion backlog: blobs",
        "`CASBlobsCondemned`: blobs in the deletion pipeline (candidates, pending and standing rows) at the last adopted GC fold.",
        {"CASBlobsCondemned": "Condemned blobs"})
    backlog_bytes = pool_ts(
        "Deletion backlog: stored bytes",
        "`CASBlobsCondemnedStoredBytes`: stored bytes of the blobs in the deletion pipeline, header included. Standing rows add nothing, their body is gone.",
        {"CASBlobsCondemnedStoredBytes": "Condemned bytes"}, unit="bytes")
    backlog_age = pool_ts(
        "Deletion backlog: age of the oldest candidate, in rounds",
        "`CASBlobsCondemnedOldestAgeRounds`: GC rounds since the oldest candidate, a blob without a confirmed deletion intent, was condemned. A value that keeps growing means the queue is stuck. No point when there is no candidate.",
        {"CASBlobsCondemnedOldestAgeRounds": "Oldest candidate age"})
    referenced = pool_ts(
        "Referenced blobs and references",
        "`CASBlobsReferenced`: blob keys with at least one surviving reference. `CASBlobReferences`: surviving references, one per file entry of a manifest. Absent while a GC shard has no count.",
        {"CASBlobsReferenced": "Referenced blobs", "CASBlobReferences": "References"})
    age = pool_ts(
        "Statistics age per host",
        "`CASPoolStatisticsAgeSeconds`: seconds since the GC leader wrote the statistics this host shows. A line that keeps rising means the numbers on this board are stale: no fold has written statistics since.",
        {"CASPoolStatisticsAgeSeconds": "Statistics age"}, unit="s", per_host=True)
    duration = pool_ts(
        "Last successful GC round duration per host",
        "`CASGCLastSuccessfulRoundDurationSeconds`: duration of the last round the host led that ended `Ok` or `TooFewChanges`. Absent until the host has led one.",
        {"CASGCLastSuccessfulRoundDurationSeconds": "Last led round"}, unit="s", per_host=True)

    fsck_age = pool_ts(
        "fsck: age of the last scan per host",
        "`CASFsckAgeSeconds`: seconds since the last `SYSTEM CAS FSCK` the host ran on the disk finished. Absent until it has run one.",
        {"CASFsckAgeSeconds": "Scan age"}, unit="s", per_host=True)
    fsck_missing = pool_ts(
        "fsck: blobs missing",
        "`CASFsckBlobsMissing` of the last scan per host: blobs that are referenced but missing from the store, which is data loss. Should be 0.",
        {"CASFsckBlobsMissing": "Blobs missing"}, per_host=True)
    fsck_hard = pool_ts(
        "fsck: other hard findings",
        "Of the last scan per host: `CASFsckManifestsMissingOrMismatched` (committed refs whose manifest body is absent or "
        "is not the ref's own), `CASFsckNamespacesChainBroken` (namespaces whose ref-log chain has a proven hole) and "
        "`CASFsckGCRunsCorrupted` (GC source-edge runs and fold seals a GC round refuses as corrupt). Each should be 0.",
        {"CASFsckManifestsMissingOrMismatched": "Manifests missing or mismatched",
         "CASFsckNamespacesChainBroken": "Namespaces chain broken", "CASFsckGCRunsCorrupted": "GC runs corrupted"},
        per_host=True)
    fsck_partial = pool_ts(
        "fsck: partial scan",
        "`CASFsckIsPartial` of the last scan per host: 1 when the scan did not cover the pool.",
        {"CASFsckIsPartial": "Partial"}, per_host=True)
    fsck_unreferenced = pool_ts(
        "fsck: unreferenced and unaccounted blobs",
        "Of the last scan per host: `CASFsckBlobsUnreferenced` (present blobs no ref names) and "
        "`CASFsckBlobsUnaccounted` (blobs outside the GC view).",
        {"CASFsckBlobsUnreferenced": "Unreferenced", "CASFsckBlobsUnaccounted": "Unaccounted"}, per_host=True)
    fsck_bytes = pool_ts(
        "fsck: stored bytes of listed blobs",
        "`CASFsckBlobsListedStoredBytes`: stored bytes of the blob bodies the last scan found, unreferenced ones included.",
        {"CASFsckBlobsListedStoredBytes": "Stored (listed blobs)"}, unit="bytes", per_host=True)

    return [
        P.row("Pool: statistics", [namespaces, namespaces_stuck, roots, ref_log, backlog_blobs, backlog_bytes, backlog_age,
                                   referenced, dedup_ratio_ts(), age, duration]),
        P.row("Pool: fsck", [fsck_status_timeline(), fsck_age, fsck_missing, fsck_hard, fsck_partial, fsck_unreferenced,
                             fsck_bytes]),
    ]
