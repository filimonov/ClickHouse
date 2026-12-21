# Fact census, part 2

Code read at `87a4515908ab` (head of PR 3167) with `git show`/`git grep` in `/home/mfilimonov/workspace/ClickHouse/cas-review-followups`.
Base is `74746eea3555`. Dashboard and rule files exported to `master/tmp/rebuild-followup/f2/utils/cas-monitoring/` for parsing.

**Headline: PR 3167 changed nothing under `utils/cas-monitoring/`** (`git diff 74746eea3555 87a4515908ab -- utils/cas-monitoring` is empty;
the same holds against the reviewed commit `565c40cc3962`, an ancestor of the base). Every dashboard and rule finding below is still open
at `87a4515908ab` unless a line says "already done". PR 3167 changed only docs (`debugging.md` 36 lines, `monitoring.md` 4 lines) and the
`ServerAsynchronousMetrics` snapshot sharing (D5).

---

## D1. A disk without pool statistics disappears from a Prometheus panel

### The reviewed panel
`utils/cas-monitoring/dashboards/prom/cas-prom-overview.json:2845` is the `expr` of panel id 44, stat `Unknown sums` (title at line 2840).
Same line at the reviewed commit and at `87a4515908ab`.

Shape of the expression (one 9.9 kB line):
`max by (namespace, chi, disk) (label_replace({__name__=~"chi_clickhouse_metric_CASPoolStatisticsGeneration_($disk)", ...}, "disk", ...)) * 0 + (((... unless on (namespace, chi, disk) max by (...) (X and on (namespace, chi, hostname, disk) (Generation == on (namespace, chi, disk) group_left () max by (namespace, chi, disk) (Generation)))) or ...) * 0 + 1) ...) + 2 * (...)`.
The left operand of the whole sum is `Generation * 0`. A disk with no `CASPoolStatisticsGeneration_<disk>` series has no left operand,
so the arithmetic drops it. Mappings: `null+nan` -> text `unknown` (blue); `0` -> `all known` (green); 1, 2, 3 -> orange texts.
`noValue` = `unknown`. The result is `instant`.

### What the panel shows when a disk has no `CASPoolStatisticsGeneration`
- Another disk with statistics is selected: only that disk's tile renders. The disk without series is **absent**; no tile, no colour. If the other tile reads `all known` it is **green**, and nothing marks the missing disk.
- No selected disk has the series: the whole result is empty, so `noValue` shows `unknown` on **blue**.
- Never red.

### Every Prometheus panel whose expression filters or joins on `CASPoolStatisticsGeneration`
All use the form `X and on (namespace, chi, hostname, disk) (Generation == on (namespace, chi, disk) group_left () max by (namespace, chi, disk) (Generation))`,
with `label_replace` building the `disk` label from the metric name suffix. A disk with no Generation series gives an empty `and`, so it drops out.
Colours below are for a disk that dropped out while another disk renders.

`cas-prom-overview.json` (all `stat`, all `instant`; Generation count = occurrences of the name in the expression):

| id | title | joins on | thresholds | absent disk shows |
|---|---|---|---|---|
| 22 | `Garbage` | CondemnedStoredBytes | blue only | no tile; none selected: `unknown` blue |
| 23 | `Fsck %` | CondemnedStoredBytes / FsckBlobsListedStoredBytes; no `hostname` matcher | blue, green 0, orange .2, red .4 | no tile; others green |
| 39 | `Live data` | BlobsReferencedPayloadBytes, BlobsReferenced | blue only | no tile |
| 40 | `Garbage %` | 16 Generation uses | blue, green 0, orange .2, red .4 | no tile; others green |
| 41 | `Refs/byte` | BlobReferencesPayloadBytes, BlobsReferencedPayloadBytes | blue only | no tile |
| 42 | `Drop rounds` | NamespacesRemovingOldestAgeRounds | blue only; `-1` -> `none waiting` | no tile |
| 43 | `Garbage age` | CondemnedOldestAgeRounds | blue, green 0, orange 5, red 120; noValue `none waiting, or unknown` | no tile; others green |
| 44 | `Unknown sums` | 54 Generation uses, 8 `unless` | blue, green 0, orange 1 | no tile (the reviewed panel) |
| 45 | `Live data growth per day` | 64 Generation uses | blue only; noValue `range under 6 h, or no data at one end` | no tile |
| 47 | `Drops` | NamespacesRemoving | blue only | no tile |
| 48 | `Drop age` | NamespacesRemovingOldestAgeRounds | blue only | no tile |

Not joined on Generation: `Stats age` (id 24, `max by (namespace, chi, __name__) (CASPoolStatisticsAgeSeconds_($disk))`; green 0, orange 1800, red 3600). It also loses a disk with no series.

`cas-prom-gc.json` (timeseries unless noted; a disk without Generation has **no line**; there is no threshold colour):
12 `Condemned blobs`; 13 `Condemned stored bytes`; 14 `Ref-log objects`; 15 `Held and stuck tables` (2 targets); 16 `Server roots live and fenced` (2);
19 `Referenced blobs and references` (2); 20 `Tables by state` (5); 38 `Garbage arrival (estimate), bytes per second` (`clamp_min(sum by (namespace, chi) (rate(CASBlobsDeletedBytes)) + on (namespace, chi) group_right () deriv(...[15m:1m]), 0)`; per-`disk` series only if present);
39 `Pool bytes by class (stacked)` (3); 40 `Deduplication: referenced and stored payload bytes` (3); 41 `Inline stock: bytes and files` (2); 43 `Manifests: count and mean size` (2);
stat 21 `Refs per blob` (noValue `unknown`, blue, mapping `null+nan` -> `unknown`); stat 42 `Inline share of stored file bytes` (same).

`cas-prom-incident.json` has no panel on pool statistics.

### Alert rules that join on or filter by `CASPoolStatisticsGeneration`
Operator set `alerts/cas-alerts-operator.yml` (metric names end in the hard-coded disk `_cas`; one copy per disk is required by the header):

| line | rule | expression core | statistics absent |
|---|---|---|---|
| 217 | `CasPoolMemberMissing` | `min by (namespace, chi) (ServerRootsLive and on (namespace, chi, hostname) (Gen == on (namespace, chi) group_left () max by (namespace, chi) (Gen))) < 3` | empty: does not fire (silent) |
| 289 | `CasPoolBlobSumsUnknown` | `max by (namespace, chi) (Gen) unless on (namespace, chi) max by (...) (BlobsReferenced and on (...) newest Gen)` or four more | fires only when Gen exists and a blob sum is missing. No Gen: silent |
| 299 | `CasPoolManifestSumsUnknown` | same for four manifest figures | same |
| 310 | `CasPoolStatisticsMissing` | `max by (namespace, chi) (CASGCIsLeader_cas) == 1 unless on (namespace, chi) max by (namespace, chi) (Gen)` for 30 m, ticket | **fires**, but only when no server of the pool shows Gen and a leader exists. A pool where some server has an older Gen stays silent |
| 322 | `CasNamespaceBacklogGrowing` | `max by (...) (NamespacesRemoving and on ... newest Gen) > 50 and ... > ... offset 10m` | silent |
| 332 | `CasNamespaceRemovalStuck` | `max by (...) (NamespacesStuckRemoving and on ... newest Gen) > 0` | silent |
| 344 | `CasGarbageShareHigh` | `max by (...) ((Condemned / (Condemned + ReferencedPayloadBytes + 256 * Referenced) > 0.5) and on ... (Condemned > 1 GiB) and on ... newest Gen)` | silent |
| 355 | `CasOldestGarbageAgeHigh` | `max by (...) (CondemnedOldestAgeRounds and on ... newest Gen) > 120` | silent |

Native-Prometheus set `alerts/cas-alerts-prometheus.yml`: same rules at lines 229, 301, 311, 322, 334, 344, 356, 367, with `and on (instance) (Gen == scalar(max(Gen)))` and no pool grouping.
Rules at 301/311 use `absent(...)`; 322 uses `max(CASGCIsLeader_cas) == 1 and on () absent(Gen)`.
"Silent" = the rule returns nothing, which an operator reads as healthy.

### Baseline series
`CASDiskIsLive` is built in `Cas::writeAdmissionMetrics` (`CasDiskMetrics.cpp:~175`) and returned by `stateMetrics`
(`ContentAddressedMetadataStorage.h:286-289`, `.cpp:480`): "exists in every state", 1 when `Live`, else 0, and it is **not** behind the
pool-identity gate of `statisticsMetrics`.
- Operator exporter: `chi_clickhouse_metric_CASDiskIsLive_<disk>`; labels `namespace`, `chi`, `hostname` (plus the exporter's own job/instance labels). The disk is only in the metric name.
- Native endpoint: `ClickHouseAsyncMetrics_CASDiskIsLive_<disk>{instance, job}`.
- Caveat: `stateMetrics` writes it only when the per-tick `CasDiskSnapshot` was built (`ServerAsynchronousMetrics.cpp:408-415`, own `try`); if `diskSnapshot` throws, `CASDiskIsLive` is missing for that tick too.
- Already used as the `$disk` variable source in all three Prom dashboards (`label_values({__name__=~"chi_clickhouse_metric_CASDiskIsLive_.+", ...}, __name__)`), by `Not live` (id 2) and by `CasWritesPaused`. No pool-statistics panel or rule uses it as the baseline.
- SQL side: `system.cas_gc` returns one row per disk per server with `NULL` figures when statistics are absent (`StorageSystemCasGc.cpp:60`: "NULL while this server shows no pool statistics or the value is unknown"), so the SQL panels do not lose a disk.

---

## D2. `extrapolate` in the SQL dashboard

Reviewed line `cas-sql-overview.json:5237` (at `565c40cc3962`) falls in panel id 54, timeseries `Delayed and rejected INSERTs per second`.
Its target option set is unchanged at `87a4515908ab`: `"extrapolate": true` (line 5243 at the head), with `format: time_series`, `intervalFactor: 1`,
`round: "0s"`, `skip_comments: true`, `add_metadata: false`, `contextWindowSize: "10"`, `editorMode: "sql"`, `useWindowFuncForTimeSeries: false`,
datasource `vertamedia-clickhouse-datasource`. Query: `sum(ProfileEvent_DelayedInserts) / $interval`, `sum(ProfileEvent_RejectedInserts) / $interval` over `system.metric_log`.

All 16 timeseries panels with `extrapolate: true` in the three SQL dashboards (the other 33 timeseries have `false`; table/stat panels set `true` but use `format: table`, where it has no effect):

| file | id | title | kind |
|---|---|---|---|
| overview | 32 | `Throttling and object-store errors per second` | counter rate (`ProfileEvent_* / $interval`) |
| overview | 34 | `Lease loss, write pauses, fencing and remounts per minute` | counter rate |
| overview | 37 | `Write rate: uploaded, reused and inline bytes per second` | counter rate |
| overview | 54 | `Delayed and rejected INSERTs per second` | counter rate (the reviewed panel) |
| gc | 23 | `GC safety counters per second (all zero when healthy)` | counter rate |
| gc | 43 | `Reclaimed bytes per second` | counter rate |
| gc | 36 | `Upload retries and give-ups per second` | counter rate |
| gc | 37 | `Cache hits and misses per second` | counter rate |
| gc | 39 | `GC read-ahead per second` | counter rate |
| gc | 4 | `Rounds per status` | `$columns(status, count())` over `cas_gc_log` |
| gc | 19 | `Blobs and manifests handled per interval` | `sum` of `cas_gc_log` round columns per interval |
| gc | 29 | `GC state written per round (bytes)` | `sumIf(phase_metrics[...])` per interval |
| incident | 3 | `S3 requests per second, by kind` | counter rate |
| incident | 5 | `Throttling, errors and CAS retries per second` | counter rate |
| incident | 13 | `CAS safety and retry counters per second` | counter rate |
| incident | 18 | `CAS events by type (filters apply)` | `$columns(event_type, count())` over `cas_log` |

12 are counter rates, 4 are log counts. No gauge has `extrapolate: true`; the gauges (async-metric panels, ids 9, 10, 21, 22, 26-28, 32, 45-49, 35, 33, 55) are all `false`.
The rejected-INSERT counter is panel 54 only; `Throttling...` panels (overview 32, incident 5) and `CAS safety...` (incident 13) are the other "counters that should not be estimated".

---

## D3. PR 3144 review item 4 on the current tree

### SQL `argMax`
`system.cas_gc` statistics columns are all `Nullable(UInt64)` (`StorageSystemCasGc.cpp:73-79`, 91-96), and ClickHouse `argMax` skips a row whose argument is `NULL`.
At `87a4515908ab`, `argMax(` appears only in the SQL dashboards. **No `argMax` anywhere in `docs/en/antalya/cas/**`, `docs/en/operations/system-tables/cas_gc*.md` or `utils/cas-monitoring/README.md`.**

Bare (not in `tuple(...)`) `argMax` over a statistics column, by `statistics_generation`:

| file | panel id / title | bare columns |
|---|---|---|
| `cas-sql-gc.json` | 25 `Pool inventory (latest GC statistics)` | `namespaces_live`, `namespaces_creating`, `namespaces_removing`, `namespaces_stuck_removing`, `namespaces_held`, `server_roots_live`, `server_roots_fenced`, `ref_log_objects`, `blobs_condemned`, `blobs_condemned_stored_bytes` |
| `cas-sql-overview.json` | 30 `Garbage now: bytes, blobs, age` | `blobs_condemned_stored_bytes`, `blobs_condemned` |

Wrapped (`argMax(tuple(col), statistics_generation).1`): gc 25 (`blobs_referenced`, `blob_references`, both payload-byte sums, `manifests_owned*`, `inline_*`, `namespaces_removing_oldest_age_rounds`), gc 48, overview 5 (`argMaxIf(tuple(...))`), overview 30 (`blobs_condemned_oldest_age_rounds`).
So the unknown-able sums are already wrapped; the bare ones are the counts the writer sets on every round, with exceptions:
- `blobs_condemned_stored_bytes` is unset on byte overflow (`CasGc.cpp:1890`, `if (!bytes_overflow)`).
- `ref_log_objects` is set inside the walk-plan branch (`CasGc.cpp:1780`; `7687` on rebuild); `namespaces_held` and `namespaces_stuck_removing` at `1867-1869` and `7681-7683`.
- The format treats every count as optional ("an absent key means unknown", `CasFoldStatsFormat.h:~15-20`), so a head written by another writer can carry `NULL` in any of them.
Still wrong on `87a4515908ab`: those 12 bare `argMax` uses can show an older generation's value next to the newest `statistics_generation`. PR 3167 did not touch them.
Other `argMax` uses (`phase` by `duration_microseconds`, `r.error`, `substring(error...)`, `hostName()` by `last_success_time`, the `Growth/day` panel 48's `argMaxIf(live, g, ...)` and `argMaxIf(value, event_time, startsWith(metric, 'CASPool...'))`) are over non-statistics columns or over async-metric `value`s that are never `NULL`.

### Docs runbook queries
`docs/en/antalya/cas/operations/monitoring.md` queries (lines 160-180, 552-575, 590-603) read `system.cas_gc` rows per server with `WHERE statistics_generation IS NOT NULL` and no `argMax`; they show one row per server, so servers with different generations are listed separately. No fix needed for item 4a.
Docs PromQL (`monitoring.md:609-610`) is `max(ClickHouseAsyncMetrics_CASPoolBlobsReferencedPayloadBytes_cas) + 256 * max(...)`, with prose "add `and on (instance)` with the newest `CASPoolStatisticsGeneration` when servers lag, as the dashboards do". The expression shown does not do it: a lagging server with a larger old value wins `max`. Still wrong at `87a4515908ab`.

### PromQL maximum generation
Dashboards: **already per disk.** Every panel above uses `== on (namespace, chi, disk) group_left () max by (namespace, chi, disk) (label_replace(Generation ...))`, and the `and on (namespace, chi, hostname, disk)` keeps the host. So item 4b (maximum across all selected disks) does not apply to `87a4515908ab` dashboards. Whether PR 3166 or an earlier fix made it so, `git diff 74746eea3555 87a4515908ab` is empty for them.
Remaining label caveats:
- `Fsck %` (overview 23) has no `hostname=~"$hostname"` matcher in its selectors; the other panels do.
- Operator alerts group `max by (namespace, chi)` of the single disk name `_cas`, so they are per pool and per disk by construction (one copy per disk).
- Native alerts use `scalar(max(Gen))` over **every** scraped instance with that disk name, with no pool grouping (see D4).

---

## D4. Metrics of different pools aggregated together

### "Model" dashboard
The review's text names "group only by `__name__`, with `namespace` and `chi` defaulting to All" and the panels "exactly one GC leader", "Last good GC", "FSCK findings/status". At `87a4515908ab`:

| panel (overview unless noted) | id | outer aggregation |
|---|---|---|
| `GC leaders` | 9 | `sum by (namespace, chi, __name__)` of `CASGCIsLeader_($disk)` |
| `Last GC` | 7 | `min by (namespace, chi, __name__)` |
| `Last fsck` | 16 | `min by (namespace, chi)` |
| `Fsck result` | 17 | `max by (namespace, chi)` |
| `Fsck scan` | 18 | `max by (namespace, chi)` |
| `Fsck finds` | 15 | `sum by (namespace, chi)` |
| gc: `GC leaders per disk (should be 1)` | 2 | `sum by (namespace, chi, disk)` |

So the Prometheus dashboards **already split by `namespace` and `chi`** in every aggregating panel except those listed below. The `Down`, `Not live`, `No pool` tiles say "One tile per pool (`namespace`, `chi`)".
Panels without `namespace`/`chi` in the aggregation:
- overview 29 `Write time left per server (s)`, gc 3 `Time since last good round, per host`, gc 4, gc 9, gc 10, gc 24, gc 25, incident 5 `Hosts that rejoined (uptime)`: raw series with their labels kept (`namespace`, `chi`, `hostname`, `disk`); no aggregation across pools.
- incident 13 `CAS requests per second by object kind`, two targets: `sum by (installation, object)` where `installation` = `label_join(namespace, "/", chi)`, or the literal `no installation label` for series from a native endpoint. The native endpoint's series carry only `instance`, so they are summed across every scraped endpoint whatever the filters (panel description says so).

### Template variables
All three Prom dashboards: `datasource`, `namespace` (`label_values(chi_clickhouse_metric_Uptime, namespace)`), `chi`, `hostname`, `disk` (`label_values({__name__=~"chi_clickhouse_metric_CASDiskIsLive_.+", ...}, __name__)`, regex strips the prefix). `namespace`, `chi`, `hostname` are `multi`, `includeAll`, current `All`, `allValue=".+"`. `disk`: `multi`, `includeAll`, current `All`, no `allValue`. Overview adds hidden `header_len` (256) and `gc_interval_sec` (60); gc adds `header_len`.
SQL dashboards: `ds`, `cluster` (`includeAll` false, one cluster at a time), `disk` (`system.cas_disks`, includeAll), `host`; incident adds `ns`, `part`, `blob`, `qid`, `etype`, `cstatus`. Pool-level SQL panels group by `disk_name`; with one cluster selected, two pools on the same disk name inside one cluster are not told apart.

### What identifies a pool today
- Prometheus operator set: the pair (`namespace`, `chi`) plus the disk name from the metric name. The alert header says "rules group by `namespace` and `chi`, so one copy judges each pool on its own".
- Native Prometheus endpoint: only `instance`/`job`; `cas-alerts-prometheus.yml` header: "add `job=...` or cluster labels to the selectors if another pool has a disk of the same name". Rules at lines 136, 154, 172, 181, 229, 268, 277, 301-367 aggregate with `max(...)`/`min(...)`/`sum(...)` over all instances.
- SQL: `system.cas_disks.pool_id` and `system.cas_pool_members.pool_id` (`StorageSystemCasDisks.cpp`, `StorageSystemCasPoolMembers.cpp`) carry the pool UUID. **No Prometheus series or label carries it**: `git grep -i 'pool_id\|pool_uuid'` in `ServerAsynchronousMetrics.cpp` and `CasDiskMetrics.{cpp,h}` is empty. Two pools in one chi, or two chis in one namespace sharing a pool, cannot be told apart or joined by the dashboards.

---

## D5. PR 3122 review

### Item 2: double `diskSnapshot` traversal. **Gone at `87a4515908ab`.**
Base `74746eea3555`: `statisticsMetrics()` called `diskSnapshot().namespaces_wedged` (`ContentAddressedMetadataStorage.cpp:509`) and `stateMetrics()` called `diskSnapshot()` (`:527`). Each walked every resident ref lane via `Pool::localState` -> `wedgedRefLaneCount` (`CasPool.cpp:467`, `:2523`; `CasRefLedger.cpp:2347`).
Head: `ServerAsynchronousMetrics.cpp:408-415` builds one `std::optional<CasDiskSnapshot>` per disk per tick in its own `try` (comment: "Built once for both metric sets that read it: building it visits every resident ref lane of the pool"), and passes it to `statisticsMetrics(snapshot)` (`:432`, declared `.h:284`, defined `.cpp:449`) and `stateMetrics(snapshot)` (`:447`, `.h:289`, `.cpp:480`). `statisticsMetrics` uses it only for `namespacesWedgedMetrics(snapshot->namespaces_wedged)` (`.cpp:~468`); `stateMetrics` uses it for `writeAdmissionMetrics`. One traversal per tick per disk. `wedgedRefLaneCount` has no other caller on this path (other callers: `Pool::localState` via `diskSnapshot`, used by `StorageSystemCasDisks.cpp:84` per query, which is a separate path).
One side effect: the snapshot is now built even when `statisticsMetrics` would return `{}` for a disk that no longer holds its identity (it returned before reaching the traversal at base). `monitoring.md` at 531 documents `CASNamespacesWedged` absent "when the disk does not hold its pool, or its state could not be read on this collection tick" (PR 3167 text).

### Item 1: `debugging.md`
Columns check: all 9 SQL blocks that name a `system.cas_*` table (lines 29, 36, 66, 79, 182, 191, 210, 282, 353 of the file at head) use only columns that exist in `ContentAddressedLog.cpp`, `ContentAddressedGarbageCollectionLog.cpp`, `StorageSystemCasGc.cpp`, `StorageSystemCasDisks.cpp`, `StorageSystemCasPoolMembers.cpp`. Identifiers I could not match are aliases (`last_success_age_seconds`, `total_ms`, `max_ms`, `max_attempts`, `events`, `blobs`). **No query names a missing column.** `system.cas_mounts` is not queried in `debugging.md`; it is mentioned only in `migration.md:511-520` as the 26.8 table that was split.
The base already had these queries (commit `7de94ba48ae1` "Add ready queries for slow inserts and retries to the CAS debugging page"), so the review item was met before PR 3167.

Scenario coverage in `debugging.md` at head (line = fence line of the ```sql block):

| scenario | covered | where |
|---|---|---|
| slow inserts | yes | 266 `query_log` by `query_duration_ms` with `CASBlobsWritten`, `CASBlobsReused`, `CASRequestReissue`, `S3WriteMicroseconds`; 282 per-query `cas_log` breakdown |
| S3 latency | yes | 296 mean read/write/head from `system.events`; 309 p50/p99 per operation from `system.blob_storage_log` (needs that log) |
| retries | yes | 322 `CASRequestReissue`, `CASRequestGaveUp`, `CASBlobPublishAttemptFailed`, `CASBlobPublishGaveUp`; 333 `cas_requests_total` by `outcome` |
| deduplication efficiency | partly | 343 and 353: blob reuse share (events, per query). Pool-level dedup ratio is not here but in `monitoring.md:172-178` and `:590-603` |
| GC progress | partly | 79 (`system.cas_gc` + last 10 `RoundFinish` rows); 182 (phases of one round). Richer queries: `monitoring.md` section `Reading GC health from cas_gc_log` (line ~615) |

"A slow HEAD that succeeds on the first attempt leaves no `BlobProbe` event": **documented** in four places:
- `debugging.md:278`: "A `BlobProbe` row exists only for a blob `HEAD` that needed retries or gave up."
- `docs/en/operations/system-tables/cas_log.md:102` ("A blob `HEAD` before an upload needed retries, or gave up") and `:248` ("On a healthy store the table has no `BlobProbe` rows").
- `health.md:341`: "`system.cas_log` does not show it. The table records decisions, not individual store retries" with the two exceptions.
- The advice to read latency from counters instead is the query at 296 (`mean_head_ms`).
Not stated in these words ("slow but first-attempt"), and `debugging.md` does not say that a slow first-attempt `HEAD` is visible only in `S3HeadObjectMicroseconds`.

---

## D6. PR 3165 review item 1

- Test: `TEST(CASObjectStorageBackendS3, HeadOfAMissingKeyIsNotARequestError)` at `src/IO/S3/tests/gtest_s3_expected_answers.cpp:1763-1782`. Suite prefix `CAS...` puts it in the CAS gtest gate.
- Client: `makeExpectedAnswersObjectStorage(server, /*for_disk_s3=*/true)` (`:1685`) wraps `makeExpectedAnswersUniqueClient(url, for_disk_s3, sdk_retries=0)` (`:381`) in a `S3ObjectStorage`. The backend is `Cas::ObjectStorageBackend(storage, Mode::Native)`: constructor defaults `single_attempt_control_plane_=false`, `attempt_timeout_ms_=0`, `connect_timeout_cap_ms_=0` (`CasObjectStorageBackend.h:76`). It calls `(*op).head(key, Retry::once())` against a scripted server with an empty script (404 to HEAD), and asserts `read=0, write=0` error deltas via `expectRequestErrorDeltas`, `s3_error` delta 0, `headRequestCount()==1`, no other methods.
- Selection: `ContentAddressedMetadataStorage.cpp:857` passes `single_attempt_control_plane_ = !read_only && mode == Native`, plus the mount's `attempt_timeout_ms` and `connect_timeout_cap_ms` (`:858-859`). `controlPlaneProfile()` returns `SingleAttempt` when set (`CasObjectStorageBackend.h:236-239`), and `controlRequest(attempt_no)` copies the profile into an `ObjectStorageControlRequest`. `head` -> `headUnder` -> `nativeHead` (`.cpp:679-687`, `:176`) -> `tryGetObjectMetadataWithNativeToken(path, false, request)` (`S3ObjectStorage.cpp:1231`) -> `clientForRetryProfile(request)` (`:1241`, `:1645-1653`) -> `getSingleAttemptClient(attempt_timeout_ms, connect_timeout_cap_ms)` (`:1589`). That function clones the base client with `base->cloneWithConfigurationOverride(cfg)` where `cfg.retry_strategy.max_retries = 0`, `retryStrategy = SingleAttemptRetryStrategy`, optional `requestTimeoutMs` and capped `connectTimeoutMs`.
- Second variant needs: construct the backend with `single_attempt_control_plane_=true` and non-zero timeouts, e.g. `5000, 5000` as `gtest_cas_s3_single_attempt_client.cpp:305-309` does (`conditionalBackendForTest`), over the same `S3ObjectStorage`; run the same HEAD of a missing key; assert the same deltas and `headRequestCount()==1`. The test must make sure the counted error path survives `cloneWithConfigurationOverride` (the clone is a new `S3::Client`; `missing_object_is_expected` is carried in the control request, `S3ObjectStorage.cpp:1241-1246`, so the flag should hold, but nothing tests it on the clone). `makeExpectedAnswersUniqueClient` returns `unique_ptr<S3::Client>`; the clone is built through `Client::cloneWithConfigurationOverride` (`Client.cpp:264`), so the storage must hold a real `S3::Client` (it does). Parametrize over `{false, true}` as `DeclaredConditionalDeleteAnswered404NoSuchKeyIsNotARequestError` does over `for_disk_s3` (`:~1800`).
- Review item 2 (PR description wording about full vs scoped fsck HEADs) is text of a merged PR, not code.

---

## D7. PR 3174 follow-ups (tests only)

Files: `tests/integration/helpers/cas_paced_body.py`, `tests/integration/test_cas_request_window/test.py`, `.../test_paced_body.py` (the review's test names live in the last two).

(a) `wait_upstream_ok(control_url, record, timeout_s)` (`cas_paced_body.py:145-155`): polls `record_of` every 0.2 s; the first time the record has `upstream_result` it asserts `status == 200` (`"PUT failed: {record}"`) and returns; no result within `timeout_s` raises `no upstream result within N s`.
The record is the proxy's trace of the one **claimed** request (the paced PUT). A retry is another request id and is not traced. So a first attempt answered 503, or reset (`status` `None`, "RemoteDisconnected"), fails the check even when the server's retry succeeds. `test_successful_retry_cannot_mask_failed_put` (`test_paced_body.py:~100-115`, parametrized 503 and `None`) pins this. Callers: `test.py:50` import, `test.py:2187` (`test_fetch_without_a_stop_completes_paced`), `test_paced_body.py:88`, `:109`.

(b) `test_list_failure_releases_the_reader` (`test_paced_body.py:176-190`): the last block expects `pytest.raises(AssertionError, match="resume.*complete")`. The only assertion raised by `resume_paced_on_exit` is `"failed to resume paced PUT: {} ({})".format(current, error)` (`cas_paced_body.py:~141`), where `current` is the record dict. `re.search("resume.*complete")` on that single line matches `resume` in `failed to resume paced PUT` (or in the key `t_resumed_mono_ms`) followed by `'outcome': 'complete'` inside the printed record. It does not match error text. The review's replacement `failed to resume paced PUT` matches the message the test means.

(c) Controls that still use a time margin (`wait_body_gate(..., min_left_s=...)`, default 5 s, asserting `left_s >= min_left_s` at the gate, `cas_paced_body.py:158-173`). `CONTROL_MIN_LEFT_S = 1` (`test.py:1336`; `CONTROL_BODY` 2 MiB at `CONTROL_RATE` 512 KiB/s):

| control | test | line of `min_left_s=CONTROL_MIN_LEFT_S` | start helper |
|---|---|---|---|
| merge | `test_merge_without_a_stop_completes_paced` (`:1608`) | `:1614` | `start_paced_merge` (`:1737`, default `min_left_s=5`, `wait_body_gate` at `:1748`) |
| mutation | `test_mutation_without_a_stop_completes_paced` (`:1620`) | `:1626` | `start_paced_mutation` (`:1809`, `wait_body_gate` at `:1822`) |
| move | `test_move_without_a_stop_completes_paced` (`:2314`) | `:2318` | `start_paced_move` (`:2293`, `wait_body_gate` at `:2301`) |

The cut cases for these start helpers use the default 5 s margin. The self-test at `:1403` uses `min_left_s=20`.
The fetch control (`test_fetch_without_a_stop_completes_paced`, `:2174-2189`) uses no margin: `start_paced_fetch(..., pause_after_bytes=256 << 10)` returns `wait_body_paused(...)` (the proxy pauses the body after exactly 256 KiB), the listing runs inside `resume_paced_on_exit`, then `wait_complete` and `wait_upstream_ok`.

---

## D8. Prose left from the base

### Writer order (verified)
`ContentAddressedTransaction.cpp:668-669`: `const Cas::ManifestId id = st.build->stageManifest(st.entries); st.build->precommitAdd(ns, ref, id);`.
`PartFolderAccess.cpp:507-508`: same order in `prepareEntries`. These are the only two non-test callers of `precommitAdd`. `CasGc.cpp:~4492-4500` states it: "No writer appends a precommit before its manifest's PUT returns, so the body was lost after it was written: by the store, or, on pools written by early pre-release builds, by writer cleanup under an ambiguous precommit append." `CAS-648` (To Do) repeats it. `cas_log.md:198` already says of `PrecommitManifestPending`: "Despite the name, it is not still being written: it was written and then lost."

### `monitoring.md:433` (unchanged by PR 3167)
Row: "An unfinished part is skipped as dead, its manifest lands later, and its removal then folds". **The sentence describes a state no writer produces.** The fold skips a precommit whose manifest body is absent and whose build is out of flight by the durable floor (`CasGc.cpp:4492-4520`, event `PrecommitSkip`/`WriterDead`). The body can reappear afterwards only if the store returns an object it had lost or not yet shown, or an operator restores it. The accounting effect (removal subtracts what was never added; figures read low until a rebuild) is real for that case. Right wording: "An unfinished part is skipped because its manifest is missing and its build is gone, and the manifest is readable again later (the store returned it, or it was restored), and the part's removal then folds". Related row at `:428` ("its manifest is missing and its build is provably dead") is correct.

### `gtest_cas_gc_pool_statistics.cpp` (unchanged by PR 3167)
- `:4333` comment "A precommit whose build died before it wrote its manifest, removed after the last fold": **wrong as a statement about a writer**. The test appends the precommit record with no body directly (`addPrecommitTransition(..., never_written)`, `:4344`), i.e. the state "manifest lost after it was written". Wording: "A precommit whose manifest object is missing (lost after the writer stored it), removed after the last fold: ...". The test name `RemovedPrecommitThatNeverActivatedKeepsItsTableAtTheCursor` and variable `never_written` carry the same wording.
- `:3641` ("A precommit whose manifest lands later holds its table") and `:3884`/`:3932` (op names "bodiless precommit", "manifest lands"): the operation is real as a model of "lost object returns"; the word "lands" suggests a delayed write. Wording: "whose manifest is restored later".
- The word "never landed" at `CasPartWriteTxn.cpp:1361`, `CasPool.h:782`, `gtest_cas_ref_install_safety.cpp:826,1034` refers to a ref or precommit body, not a manifest: not this model.

### Other statements of the old model (grep over `docs src tests utils`, untruncated)
- `docs/en/antalya/cas/operations/debugging.md:588` (edited by PR 3167): "A missing manifest of an unfinished part is skipped, as a regular round skips it." The context is a part removed after the table's position. The regular round skips only when the build is out of flight by the floor, else it holds (`CasGc.cpp:4492-4520`); the rebuild refuses for a live precommit with a missing body regardless (`CAS-648`). The sentence leaves out the "build is gone" condition.
- `debugging.md:646` (edited by PR 3167): "Writers store the manifest before the precommit, so the object was lost after it was written": correct.
- `garbage-collection.md:942`: "A `PrecommitManifestPending` hold ends ... once the manifest is readable again, or once the durable floor of the writing server passes the part's build": consistent.
- No hit for "still uploading the manifest", "before it wrote its manifest" or "never landed" (manifest sense) in docs; the old table row at `debugging.md:646` ("A writer is still uploading the manifest") was fixed by PR 3167.
- Source comments at `CasGc.cpp:3896` ("whether the missing manifest belongs to an unfinished part or to a committed one") are neutral.

---

## D9. Backlog (`docs/superpowers/cas/backlog/tasks/`, 616 files)

Relevant hits only (many matches for `debugging.md`, `paced`, `request_window` are incidental). Status as in the front matter.

| id | status | asks | overlaps |
|---|---|---|---|
| CAS-289 | Done | Dashboards + alerts. Line 84 (uncommitted edit): "Open review comments on the dashboards (argMax over Nullable, generation per disk, a disk without statistics dropping out of a panel, extrapolate, pools aggregated together) go to the review follow-up, not to this task" | D1-D4 |
| CAS-289.1 | To Do | Build the Grafana board from `cas_gc_log`, `cas_log`, `metric_log` (ref lane, write safety, GC flow) | D2 (new panels) |
| CAS-289.3 | To Do | Dashboard v2 panels blocked on signals (GC state, absolute backlog, round in progress, S3 failures after retries, pool size) | D1/D4 |
| CAS-289.5 | To Do | Make every Overview tile go red under fault injection; record screenshots | D1 (verifies thresholds) |
| CAS-356 | To Do | Retarget soak cards and Grafana drilldown to lease counters | none (older Grafana kit) |
| CAS-4 | To Do | Map GC alert signals onto existing surfaces; missing-data handling, resets, disabled GC | D1 (alert behaviour when absent) |
| CAS-639 | To Do | Test and tune the monitoring-kit alerts: 7 rules without promtool case, `CasPoolMemberMissing` has pool size 3 fixed, no CI run | D1, D4 |
| CAS-643 | To Do | Operators see log-only states: pool members by state, member claim time, bytes of outdated parts | D4 (a pool-identity/gauge ask) |
| CAS-291 | Done | Reduced and renamed columns of the CAS system tables; documents example queries | D5 item 1 |
| CAS-563 | To Do | Make two `test_cas_request_window` predicates wait for the committed part | D7 (tests only; different predicates than `wait_upstream_ok`, `resume.*complete`) |
| CAS-398 | To Do | Decide adaptive first-attempt timeouts for control-plane single-attempt clones | D6 (the clone that the HEAD test would exercise) |
| CAS-399 | To Do | Make non-S3 storages honour or reject the single-attempt flag | D6 |
| CAS-168 | To Do | Log retryable statuses of the single-attempt S3 client at Debug | D6 (same clone) |
| CAS-76 | To Do (edited, uncommitted) | Do not count expected 412/404 as `S3_ERROR` and skip the stack trace | D6 (PR 3165 follows its 404 half for HEAD) |
| CAS-231, CAS-439 | To Do | Classify RustFS 412 without log noise; MinIO `404 NoSuchKey` on a retried PUT | D6 (expected answers) |
| CAS-405.6, CAS-524, CAS-577 (Done), CAS-571, CAS-147 | mixed | Validate `cas_request_window_ms`, bound cancellation, upload stop | D7 (same integration module; none names `wait_upstream_ok` or `min_left_s`) |
| CAS-648 | To Do | Rebuild and regular round must treat a precommit with a missing manifest body the same; FSCK reports it; the skip event's reason `WriterDead` is wrong after a promote | D8 (confirms the writer order and the real state) |
| CAS-634 | To Do | Keep data when the store loses or **delays** an acknowledged blob (SUP-31831) | D8 (the "lands later" state is a delayed or lost object) |

No task has `CASPoolStatistics` in its text, none names `wait_upstream_ok`, `min_left_s`, `extrapolate` as a dashboard option, or `HeadOfAMissingKeyIsNotARequestError`. `extrapolate` hits in CAS-501 and CAS-532 are about measurement, not Grafana. `argMax` appears only in CAS-289.

---

## Could not establish
- Whether PR 3166 or an earlier commit fixed the PromQL "generation across disks" in the dashboards. I compared only `565c40cc3962` (the reviewed commit) and `87a4515908ab`: the dashboard files are identical, and `565c40cc3962` is an ancestor of the base. The 3144 review text refers to an older commit I did not diff.
- The exact `description`/label set of `CASDiskIsLive` as the operator exporter emits it (`pod`, `instance` or `job` may be added by the scrape config); read only from the alert tests (`{hostname="h1"}`) and the dashboards.
- Whether `missing_object_is_expected` survives `cloneWithConfigurationOverride` in a counted-error assertion; I read the plumbing, no test covers it, and I ran nothing.
- Whether any real store returns a lost manifest later (D8): the code and `CAS-634` name delayed visibility as a cause, no log evidence in this census.
- Whether the SQL `argMax` bare columns produce a wrong value in practice: `NULL` in those columns at the newest generation needs a head without them (only the overflow case at `CasGc.cpp:1890` is concrete).
