# CAS observability: metrics, logs, command output, GC state and pool statistics

Status: draft 5, 2026-12-04. **Not approved.** Three review rounds ended in REJECT (astra 1, astra 2, sol 1); the
last one (`review/observability/sol_r1.findings.txt`, 279 k tokens, 23 MAJOR) is not applied. The rounds do not
converge on a document of this breadth: each finds a new set of step-level defects of the same size. This document
stands as the direction, the rules, the glossary and the per-item inventory of intended changes. Each step of
[Order of work](#order) gets its own short spec and plan before it is built, and the sol findings for that step are
its input. Steps 1 to 3 add and integrate and break no reader; steps 4 to 8 change the surface and wait for the
owner. Reviews: `tmp/gc-bastille/review/observability/` (astra round 1: REJECT, 206 k tokens;
its findings are applied here, see [Review record](#review-record)). Code base: `cas-pr1` at `8a212b543b62` (head of
https://github.com/Altinity/ClickHouse/pull/3000). Inventory: `tmp/gc-bastille/research/observability/`. Per-item
tables: `2026-12-03-cas-observability-appendices.md` (A to G). Old-to-new names:
`2026-12-03-cas-observability-remap.tsv`.

## Intent {#intent}

An operator understands the state and the cost of a CAS disk from `system.*` tables and metrics without knowing the
internals. Today there are 216 `ProfileEvents`, 128 of them readable only by the authors; two system logs that put the
same fact in a column for one event and in a text map for another; command output with its own vocabulary; no view
of what GC is doing now; and pool totals only from a full `fsck`.

## Goals {#goals}

1. `system.events` holds CAS events an operator or support engineer can act on.
2. `system.cas_log` and `system.cas_gc_log` follow one set of rules that match ClickHouse practice.
3. `SYSTEM CAS ...` statements and `clickhouse-disks cas-*` commands use the names and units of the logs and metrics.
4. `system.cas_gc` shows the current state of GC on every server.
5. Asynchronous metrics show pool statistics: objects, bytes, deduplication, inline data, backlog, last round.
6. GC gets no fragile bookkeeping for statistics: a number is published only when it is known to be right.

## Non-goals {#non-goals}

- Dashboards and alert rules.
- A change of an existing on-store format, with one backward-compatible exception: the fold seal gets one optional
  key that names the new statistics object.
- Compatibility of the SQL surface: names change in one release.
- New diagnostics beyond what the open backlog tasks and the UX study ask for.

## Glossary {#glossary}

One word per thing, on every surface.

| Term | Meaning | Column or label |
|---|---|---|
| pool | the shared store under one prefix | (the disk names it) |
| disk | the CAS disk of this server; a wrapper disk reports its base CAS disk. The name is local to a host: two servers may name one pool differently | `disk_name` |
| server root | one server's member identity in the pool | `server_root_id` |
| mount | one ownership incarnation of a server root, identified by its writer epoch; a process can remount into a new one | `writer_epoch` |
| namespace | one table's directory in the pool | `namespace` |
| namespace life | one catalog incarnation of a namespace | `namespace_life_id` |
| ref | a name in a namespace that points at a manifest (a part) | `ref_name` |
| ref log record | one appended transaction of a namespace's ref log | `ref_log_id` |
| manifest | the file list of one part | `manifest_id` |
| blob | one content-addressed file body | `blob_hash` |
| reference | one use of a blob by a manifest | (counted) |
| build | one writer transaction that produces a part | `build_id` |
| round | the GC round number an attempt works toward; `is_committed` says whether the attempt committed it | `round`, `is_committed` |
| round attempt | one run of the GC round function; several attempts can carry one round number | `round_id` |

Bytes: "payload bytes" are the bytes of the file; "stored bytes" include the envelope. A column says which.
Blobs: "referenced" means at least one reference in the adopted GC state; "present" means the object is in the store.

## Decisions {#decisions}

| # | Decision | Origin |
|---|---|---|
| D1 | Statistics are what GC already has (section [Pool statistics](#stats)): no `LIST`, no pass of its own; a number is absent rather than doubtful. Byte sums of lives that predate the change, and deduplication in bytes, are left out of version 1. | owner, revised in draft 3 |
| D2 | No events for debug builds only. An event that only a test reads is replaced by an oracle that keeps the tested invariant; an event that answers an operational question stays. | owner |
| D3 | Requests are counted at two scopes: a compact set of attributed events `CAS<Object><Request>Requests` in `system.events` (per query and per round), and the labelled family `cas_requests_total` with outcomes (per server). The outcome matrix is not in `system.events`. | **revised in draft 3**, see the review record |
| D4 | `system.events` gets "what happened to objects" events. | owner |
| D5 | `cas_log` writes one row per manifest activation or release, with blob hashes and sizes in arrays. No row per reference. | owner |
| D6 | Renames happen at once. The schema change rotates the log tables. | owner |
| D7 | `system.cas_gc` has one row per CAS disk on every server, also when idle or not the leader, with `ProfileEvents` and live `phase_metrics`. | owner |
| D8 | Referenced blobs and references are counted from the reducer's final state. | owner |
| D9 | The stabilization branch's observability commits are part of this work (branch `work/antalya-26.8/cas-stabilization-small-2`): `a09adb19ae81`, `df5843018039`, `e991ac44cb39`, `3d370e4e7477`, `3999074b07b0`, `f111a868a866`, `640061b28a97`, `5fc30db219d3`, `606d6805a3d9`, `5fa575a76deb`, `1d4c01fd4291`, `a531ef0e7f0c`, `8755fc25888c`, `ac8530c9e631`, `e0737ab4cba7`, `1ccd9d4bd5c6`. | owner |

## Rules {#rules}

### R1. Where a measurement goes {#r1}

Classify a measurement by its entity, its scope (one query or round, this process, the pool), its interval (now,
since start, one operation) and the question it answers. Two measurements are duplicates only when all four agree.

| Kind | Home |
|---|---|
| An exact gauge of this process, changed at lifecycle transitions | `CurrentMetrics` |
| A value sampled periodically, or a pool value read from the store | an asynchronous metric |
| An identifiable entity and its diagnostic state | a virtual table |
| A count of things that happened, needed per query or per round | a `ProfileEvents` event |
| A count with dimensions, needed per server | a labelled family in `system.dimensional_metrics`, registered as a `Counter` |
| A decision about one object, with its identity | a row in `system.cas_log` |
| The work of one GC round attempt or phase | a row in `system.cas_gc_log` |

A measurement is removed when no operational question needs it. Its test readers move to an oracle that preserves
the tested invariant.

### R2. Events {#r2}

1. Names: `CAS<EntityPlural><ActionOrResult>` for counts (`CASBlobsWritten`); `CAS<Subject><Action>Bytes` for bytes
   (`CASBlobsWrittenBytes`); suffix `Microseconds` for durations. `CacheHits` / `CacheMisses` pairs keep that form.
   The registered `ValueType` matches the unit.
2. Requests: `CAS<Object><Request>Requests` (`CASBlobHeadRequests`) with `Object` in `Blob`, `Manifest`, `Ref`,
   `Intent`, `ServerRoot`, `GCState`, `Other` and `Request` in `Put`, `Head`, `Get`, `Delete`, `List`. One event per
   cell that can count; no outcome in the name. Each counts backend calls, failed ones included; a streamed read
   counts when the stream is obtained. The `Requests`
   suffix keeps the new names apart from today's `CASBlobHead`-style names, which count other things.
3. An outcome gets its own event only when an alert or a per-query or per-round diagnosis needs it (a failed remount,
   a failed delete, a retry). The request x object x outcome matrix is never spelt out as events.
4. The description states the counting boundary: attempts or completed work, whether retries count, distinct objects
   or references, and what a failed round contributes.
5. A new event comes with the question it answers and why an existing event, at the same scope, does not.
6. A counter stays wherever aggregate alerting or attributed counting is still needed. A diagnostic detail may
   become log-only when those uses are retired, and the loss of availability is recorded.

### R3. System tables and logs {#r3}

1. **Typed columns** hold stable identities, dimensions and measures needed for ordinary diagnosis, including a
   field useful to one event type. **Numeric maps** hold extensible counters (`ProfileEvents`, `phase_metrics`,
   `counters`). There is no heterogeneous text map.
2. **One name, one format** for a fact across `cas_log`, `cas_gc_log`, `cas_mounts`, `cas_gc` and command output, as
   in the glossary.
3. **A column has one entity, one unit and one counting definition.** Whether it applies may depend on the row
   type. A duration or a counter map describes the operation its row stands for.
4. **Bounded machine-read classes are `Enum8`** with explicitly numbered PascalCase values, acronyms kept (`GC`).
   Text for people (`reason`) is `LowCardinality(String)` and is not an interface. Where `event_type` and `status`
   do not separate cases that a reader selects on, a bounded `reason_code Enum8` does; only distinctions with a
   reader get a code.
5. **`event_type` names an operation; `status` says how it ended.** A row of a completed operation is not named
   in the past tense (`BlobDelete` with `status`, not `BlobDeleted`), as `system.blob_storage_log` does. Stated
   exceptions: finding rows, `GCManifestBatch`, and start markers; each documents when it is emitted.
6. **Units in the name.** Ordinary durations are `duration_microseconds` on every CAS surface. Sizes end in
   `_bytes`.
7. **Errors:** `error_code Int32`, `error String`; 0 and empty mean none.
8. **Standard columns:** `hostname`, `event_date`, `event_time`, `event_time_microseconds`, `query_id`,
   `thread_id`, `thread_name`, taken where the row is emitted.
9. **Counters are named for the entity** and have one definition on every surface. "Deleted" means confirmed absent
   after the delete.
10. **Missing values.** An applicable but unknown measure is `NULL`. Zero is a measured zero. An identity that does
    not apply is empty or 0, stated per column. A key absent from `phase_metrics` or `counters` is unavailable, not
    zero. `ProfileEvents` keeps the upstream meaning: an absent event is zero.
11. **Comments:** meaning, unit and missing-value rule in one or two sentences; enum values in a list after them.
12. **Joins:** GC rows join on `(hostname, disk_name, round_id)`. `round` alone does not identify an attempt.
13. **Arrays** in one row are aligned by index and say so.

### R4. Commands {#r4}

1. A result-set statement uses the glossary names and starts with `disk_name`.
2. A tool prints the same fields as JSON lines on stdout, with one type contract (integers as numbers, enums as
   strings, `null` for unknown, a `kind` field per line). Text for people, progress and notes go to stderr.
3. Mutually exclusive outcomes are one enum. Completeness of a scan and coverage of its checks are separate fields.
4. Established corruption is `CORRUPTED_DATA`. A failed read, a timeout or a cancellation keeps its own error.
5. A total reuses a statistic's name only when population, snapshot and byte definition are identical.

## Events {#events}

Object events (D4):

| Event | Counts |
|---|---|
| `CASBlobsWritten`, `CASBlobsWrittenBytes` | blob bodies published (a new incarnation), payload bytes |
| `CASBlobsReused`, `CASBlobsReusedBytes` | blobs found present, so no upload; payload bytes |
| `CASManifestsWritten` | manifests published |
| `CASInlineFilesWrittenBytes` | payload bytes of files stored inside manifests |
| `CASRefLogRecordsWritten` | records appended to ref logs |
| `CASBlobsDeleted`, `CASBlobsDeletedBytes`, `CASManifestsDeleted` | objects GC confirmed absent after its delete |

Request events (D3): the cells of `Object` x `Request` that can count; 33 (Appendix A). Blob bodies are read
through the ordinary disk read path, so there is no `CASBlobGetRequests`. They exist on every backend,
including the local one, and are attributed to the query or round. Family `cas_requests_total` (labels `object`,
`request`, `outcome`) holds the outcome breakdown per server; family `cas_relink_confirmations_total` (labels
`answer`, `reason`) the relink answers. Label values, the counting of mixed-kind batches and the outcome precedence
are fixed in Appendix A.

Appendix A gives every existing event one fate.

## `system.cas_log` {#cas-log}

Columns (types and comments: Appendix B):

- standard (R3.8), `disk_name`, `server_root_id`
- `event_type Enum8` (operation names), `status Enum8`, `reason_code Enum8`, `error_code`, `error`, `reason`
- identity: `namespace`, `ref_name`, `new_ref_name`, `manifest_id`, `old_manifest_id`, `blob_hash`,
  `object_version`, `old_object_version`, `object_key`, `build_id`, `ref_log_id`, `target_server_root_id`,
  `writer_epoch`, `namespace_life_id`, `round`, `round_id`, `condemn_round`
- measures: `payload_bytes`, `stored_bytes`, `duration_microseconds`, `attempts`
- manifest rows (D5): `blob_hashes Array(String)`, `blob_payload_bytes Array(UInt64)` (aligned), `inline_files`,
  `inline_payload_bytes`
- `counters Map(LowCardinality(String), UInt64)`: the totals of an administrative operation (a GC state rebuild, a
  pool member removal, a manifest batch), one durable summary row each

Removed: `detail`, `object_kind`, `object_hash`, `token`, `generation`, `at_version`, `outcome`.

Volume: a round writes at most 1000 manifest rows per namespace. Beyond that it writes one `GCManifestBatch` row for
the namespace with `counters` (manifests activated, released, references, payload bytes) and no further manifest
rows for it in that round. Manifest rows are emitted when the fold accepts a ref log record, not when it reads a
body, so the count per namespace is known at that point. They describe transitions accepted by this attempt: an
attempt whose fold is aborted later has written rows for work it did not commit, and `round_id` joined with
`is_committed` tells. A pending `GCManifestBatch` row is flushed when the attempt fails. This covers a first fold of a large table, however many rounds it takes, and any other
mass change, with no state to keep.

`RefResolve` rows are written for failures only.

## `system.cas_gc_log` {#cas-gc-log}

- `event_type Enum8('RoundStart', 'Phase', 'RoundFinish')`.
- Every row: `round_id`, `round`, `trigger`, `query_id`, `server_root_id`, `gc_id`. `RoundFinish` has `is_committed`,
  set at the successful `gc/state` replacement, so an attempt that failed after its commit differs from one that
  failed before it.
- `duration_microseconds`: the round attempt on `RoundFinish`, the phase on `Phase`.
- `status Enum8`; `error_code`, `error`. A phase row has `Ok`, `Failed` or `Cancelled`; the failure is recorded at a
  catch boundary that knows the exception and rethrows.
- Round counters by R3.9, one definition each (Appendix C).
- `phase Enum8`: 18 phases named for what they do, and `None`.
- `phase_metrics Map(LowCardinality(String), UInt64)`: keys in snake_case with unit suffixes; booleans as `is_*`,
  0 or 1; no fact twice within one row; a measurement of the phase stays a key when the round's total cannot
  answer the phase's question. A phase publishes its completed work also when it fails: keys are updated after
  each completed chunk, not only at the end.
- `ProfileEvents`: the work of the round attempt or the phase, pool workers included.

## Attribution of pool work {#attribution}

Today a round's `ProfileEvents` are the round thread's own counters.

1. Each round attempt owns a thread group (`ThreadGroup::createForBackgroundOperation`), child of the query's group
   for a manual round. GC I/O pool jobs attach to it (`ThreadGroupSwitcher`), as pipeline workers do.
2. `RoundFinish` and `Phase` snapshots read the group's counters, not the thread's.
3. A phase's counters are "work executed between its start and its end". Before a phase takes its final snapshot it
   waits for the pool jobs it issued, on success and on failure.

## `system.cas_gc` {#cas-gc}

One row per CAS disk on every server. Reading it does no store I/O.

| Column | Type | Meaning |
|---|---|---|
| `disk_name`, `server_root_id`, `gc_id` | | this server |
| `state` | `Enum8('Running', 'Idle', 'Follower', 'Stopped', 'Disabled')` | |
| `is_leader` | `UInt8` | |
| `leader_gc_id` | `String` | the lease owner this server last observed |
| `leader_server_root_id` | `String` | from the adopted statistics object when its `gc_id` equals `leader_gc_id`; empty otherwise |
| `leader_last_progress_time` | `Nullable(DateTime)` | last time this server saw `leader_gc_id`'s lease or heartbeat advance; reset when the observed owner changes |
| `last_check_time` | `Nullable(DateTime)` | last scheduler tick here |
| `round_id`, `round`, `trigger`, `query_id` | | the attempt in progress; empty unless `Running` |
| `round_start_time`, `round_elapsed_microseconds` | | |
| `phase`, `phase_elapsed_microseconds` | | |
| `phase_done`, `phase_total` | `UInt64`, `Nullable(UInt64)` | units of work of the phase; `NULL` total when not known in advance |
| `phase_metrics` | `Map(LowCardinality(String), UInt64)` | live keys only: the whitelist of Appendix D.6 |
| `ProfileEvents` | `Map(LowCardinality(String), UInt64)` | the round attempt's group counters so far |
| `last_round_status`, `last_round_duration_microseconds`, `last_round_end_time`, `last_error_code`, `last_error` | | the last finished attempt here |
| `last_success_time` | `Nullable(DateTime)` | |
| `next_round_time` | `Nullable(DateTime)` | |
| `deferred_rounds` | `UInt64` | consecutive deferred attempts |
| `blobs_pending_delete`, `blobs_pending_delete_bytes` | `Nullable(UInt64)` | count from the adopted seal, bytes from the adopted statistics object |
| `namespaces_held` | `Nullable(UInt64)` | `NULL` when no adopted statistics object says |

Mechanics: one state struct owned by the scheduler, under a short mutex. Writers: the scheduler (round and state
transitions) and the phase timer (phase start, end, and live keys where a loop turns). The phase reset is one
assignment under the lock. The `ProfileEvents` snapshot reads the round's thread group, which the struct holds by
shared pointer. A live key shows completed batches: a phase that learns its results when a batch of jobs returns
advances then, not per request. No overall percentage.

## Pool statistics {#stats}

Asynchronous metrics, one map per metric keyed by `disk` (the upstream shape of `DiskTotal`). The four existing
`CASGC*_<disk>` metrics take this shape. Names: Appendix D.3. The design follows a focused review
(`review/observability/astra_baseline.findings.txt`).

Version 1:

| Statistics | Source | Cost |
|---|---|---|
| namespaces by state; server roots live and fenced; ref log objects; blobs pending deletion, count and stored bytes (the bytes are summed per shard into the statistics object; the seal has only counts), and rounds since the oldest was condemned; leader; namespaces stuck removing | what a round already lists, reads and seals | none |
| last round duration and status, age of the last success | this server's scheduler; server-local, not a pool value | none |
| referenced blobs and references, hence deduplication by count | the reducer's final state per GC shard: surviving references, and one blob per key with a positive degree, orphan retirements included | none; a shard carried unchanged keeps its numbers; a shard not reduced since the last discontinuity is unknown, and stays so on an idle pool; a fresh empty shard is zero; the pool count is absent while any shard is unknown |
| per namespace life that GC folded from its first record: manifests owned, their stored bytes, payload bytes, inline payload bytes | kept by the fold from the manifest bodies it reads anyway | none |
| stored bytes of GC's own state | sizes of the runs and seals the round writes | none |
| exact presence in the store, including debris | the last `SYSTEM CAS FSCK` run on this server, kept in memory until restart and published as `CASFsck*` metrics with the age of that run; the offline tool publishes nothing; never mixed with the above | the `fsck` the operator ran |

Rules for the per-life sums:
- **Population:** distinct manifests owned by a committed ref or a precommit at the life's adopted cursor ("logical
  ownership"). The metric names say "owned", not "committed parts".
- **Trusted ownership histories.** The writer validates every ref log record against the ref table before it is
  accepted: a second owner for a manifest and a removal of an absent binding are rejected at append and at replay
  (`Pool/CasRefProtocol.cpp:296-348`). The fold therefore treats the owner transitions of an accepted record,
  applied once in cursor order, as membership changes. It does not validate membership itself; a log that violates
  the writer's invariant makes the sums wrong, as it makes the ref table wrong.
- **Count and bytes are separate.** The owned-manifest count of a life follows the transitions and is always known
  for a life folded from its start. The byte sums need the manifest body: a transition whose body could not be read
  makes the life's byte sums unknown. When the life's owned count reaches zero, its byte sums are zero again and
  known. A life that is terminally removed but still in the catalog is known zero.
- **From the start only.** A life has sums only if the fold began at its first record (`{life_epoch, 1}`). A life
  found already in progress has unknown sums.
- **Staged and adopted.** Changes are staged per ref log record next to its deltas, discarded with them, cleared on
  a ref-fold abort, and counted when the round commits, also in a round whose deletions are suppressed.
- **Lives are catalog incarnations.** A reborn namespace inherits nothing. A life in state `Removing` still counts
  until its terminal removal folds.
- **Pool sums** are published only when every life in the round's catalog cut has known sums. Otherwise the pool
  metric is absent and `CASNamespacesWithoutStatistics` says how many lives are unknown. Per-life values are not
  published as metrics (cardinality); `system.cas_gc` does not carry them either.

Storage: an immutable statistics object per GC generation and attempt, written before the fold seal that names it
through one new optional key (a reader that does not know the key skips it) and adopted with the seal by the
`gc/state` replacement. A leader reuses a parent object from memory only when its generation, attempt and checksum
equal those of the adopted parent seal; otherwise it reads it. A losing attempt's object is unreachable debris and is pruned with the attempt's other
artifacts. The population, the covered cursors and the statistics advance together through the same adopted seal.
Writing the statistics object is part of the fold: if it fails, the round attempt fails like one whose seal write
failed, and the next attempt retries. So a discontinuity arises only when an older binary led a round, or when the parent's object is absent or fails
its checksum. Then the next
leader does not continue from an older object; the per-life sums become unknown, the reducer counts repair
themselves as shards are reduced. The object holds per-shard counts with their known / unknown state, per-life sums
with their validity, and the leader's `server_root_id` and `gc_id`. A shard with no parent run and an empty
condemned summary is known zero, also on a pool that predates the change. Followers read the seal's metadata and the
head of the adopted object when the generation changes, at most once a minute, and publish it with its age
(`CASPoolStatisticsAgeSeconds`). `CASNamespacesWithoutStatistics` counts lives with unknown byte sums; which lives
they are is in the `Phase` row of the fold (a key per cause).

Not in version 1, with the reason:

| Left out | Why |
|---|---|
| payload bytes of distinct referenced blobs, hence deduplication in bytes | run rows carry no size; maintaining the total needs the size at every crossing of a blob's degree through zero, and a bootstrap needs the union of blobs over all lives at one cut. Deduplication in bytes is visible per server and per query from `CASBlobsWrittenBytes` and `CASBlobsReusedBytes`. Savings, when built, are payload minus inline payload minus distinct blob payload |
| a baseline pass for lives that predate the change | correct only as "one exact owned set at the adopted cursor, restart when the cursor moves, discard on leader change", plus snapshot validation and the case of a snapshot above the cursor. It would let old pools show byte sums; until then they show counts and the `fsck` metrics. To be decided after version 1 |
| a `LIST` pass for present objects | no new `LIST` (owner) |
| `SYSTEM CAS GC REBUILD` as a baseline | refuses on a healthy state, discards GC knowledge, safety with live writers not established (CAS-141, CAS-142, CAS-144, CAS-145) |
| `fsck` as a baseline | another population at another cut; its `referenced_logical_bytes` also leaves out inline entries |

## Commands {#commands}

Appendix E: per statement and tool, old output, new columns and fields, statuses, exit and error codes.

- `SYSTEM CAS GC RUN`: `status`, `round_id`, `duration_microseconds`, the round counters, backlog columns.
- `SYSTEM CAS FSCK` and `cas-fsck`: one field set. Three separate things: findings (counts by class), `is_complete`
  (the scan reached the end), and `checks` (which checks ran). A clean result with a check not run says so.
  Confirmed corruption exits with `CORRUPTED_DATA`; an unread object or a timeout with its own error. Precedence is
  stated per tool.
- No constant `status` column where a statement cannot return anything else.

## Order of work {#order}

One branch, `work/antalya-26.8/cas-observability`, from the head of
https://github.com/Altinity/ClickHouse/pull/3011; it is cut into pull requests on `antalya-26.8` afterwards. Each
step leaves the branch green.

| # | Step | Contains |
|---|---|---|
| 1 | Integrate | the D9 commits |
| 2 | Attribution and state | round thread group, group snapshots, phase boundaries, phase failure capture; the scheduler state struct (not yet exposed) |
| 3 | New signals | every new event name: object events (D4), request events and families (D3), and the new names of renamed events, all next to the old ones |
| 4 | Log schemas | `cas_gc_log` and `cas_log` in full (each table rotates once), `SYSTEM CAS GC RUN`, and their readers |
| 5 | Old events | removal of the old event names, `cas_mounts.disk_name`, and their readers. An old event whose replacement is a metric of step 7 (`CASGCStuckRemovals`) stays until step 7 |
| 6 | `system.cas_gc` | local columns |
| 7 | Statistics | the statistics object and its adoption; round-derived values and reducer counts; follower columns of `system.cas_gc`; then per-life manifest sums; `CASFsck*` metrics |
| 8 | Remaining commands | `fsck`, tools |

Old and new signals coexist from step 3 until their step removes the old ones, so no step removes a measurement
before its replacement exists.

Counters that stay because an alert needs them and a successful round can still raise them:
`CASBlobReferenceRemovalsUnmatched`, `CASBlobsPresentAfterDelete`, `CASBlobVersionsUnrecognized`,
`CASRefCleanupAuthorityUnverified`.

`blobs_deleted` and `CASBlobsDeleted` count delete decisions confirmed absent, per attempt; an attempt that does not
commit can repeat them, and `blobs_already_absent` is the subset that was gone before the delete.
`CASBlobsDeletedBytes` is the stored size of those blobs, not space reclaimed.

## Remapping of names {#remap}

`2026-12-03-cas-observability-remap.tsv`: one row per renamed, moved or removed name; columns `surface`, `old`,
`new`, `new_location`, `step`, `note`. Generated from Appendices A to E; the single source for updating readers.

| Reader | Where | When |
|---|---|---|
| tests | `src/Disks/tests`, `tests/queries`, `tests/integration` | in the commit that changes the surface |
| soak harness, GC bench, yardstick | `utils/ca-soak`, `utils/cas-yardstick` on branch `cas-gc-rebuild` | a matching commit per step |
| docs | `docs/en/operations/system-tables`, `docs/en/antalya/cas` | in the commit that changes the surface |
| regression suite | https://github.com/Altinity/clickHouse-regression, `cas/` | a matching change per step |
| dashboards | the otel.demo Grafana | by its owner, from the remap file |

The regression suite runs against several server builds, and builds of one version can differ. Its name module
(`cas/names.py`) decides by capability: it asks `system.columns` and `system.events` once per server which names
exist, and resolves each logical name to the one present.

## Backlog {#backlog}

Appendix F assigns each open observability task and each UX finding without a task to a step, or marks it out of
scope with the reason. No new task is filed for work inside this spec.

## Review record {#review-record}

Astra round 1 (`review/observability/astra_r1.findings.txt`), verdict REJECT. What changed:

| Finding | Change |
|---|---|
| Rules were scope-blind and contradicted their own application | R1 to R4 rewritten with the reviewer's wording; glossary added; missing rules added (joins, arrays, missing values, counting boundary) |
| D3: `blob_storage_log` has no `HEAD` or `LIST` rows and the local backend has no `S3*` events, so per-query checks could not be kept | **D3 revised**: a compact set of attributed request events stays in `system.events`; the family keeps the outcomes. This departs from the owner's "only in `system.dimensional_metrics`": that choice loses four stateless tests and the question "which kind of object made this query or phase expensive" |
| `fsck` cannot give a baseline; a missed write of a singleton makes sums wrong; a deposed leader can overwrite it | **D1 revised**: an immutable statistics object per generation and attempt, adopted with the seal; no baseline from `fsck`. A `LIST` pass was drafted and removed on the owner's word. A baseline pass by `GET`s ("variant A", accepted by the owner pending a second opinion) was reviewed separately (`astra_baseline.findings.txt`): correct only with rules that amount to restart-on-cursor-change, so it and deduplication in bytes are left out of version 1; manifest sums count membership changes, not signed events |
| Attaching workers is not enough | round thread group, group snapshots, phase boundaries |
| Live counters were not live | whitelist of live keys, batch-completed progress |
| Past-tense event names with failure statuses | R3.5: operation names |
| `disk_name, round` is not a key; lost transition endpoints and administrative summaries | `round_id` on GC rows; `old_manifest_id`, `old_object_version`; a `counters` map on summary rows |
| First-fold exemption by "no parent seal" is wrong | per namespace life, by its cursor |
| Order removed signals before their replacements | steps 3 to 5 reordered |
| Version-keyed mapping cannot tell builds apart | capability-keyed |

Not accepted: "do not stack on PR 3000". The owner chose one branch on top of PR 3011, cut into pull requests later.

Astra round 2 (`astra_r2.findings.txt`, 165 k tokens), verdict REJECT with small fixes, all applied in draft 5:
`is_committed`; nullable live and command backlog; `reason_code`; microseconds on every surface; four alert counters
kept; trusted-ownership contract for manifest sums and the zero-ownership repair of byte sums; identity check of a
cached parent statistics object; no pool-wide "last round duration"; abort contract for manifest rows; new names of
renamed events introduced in step 3; `CASGCStuckRemovals` kept until its gauge exists.

## Open questions {#open}

1. The final list of `reason_code` values: only distinctions that a test or a tool selects on.
