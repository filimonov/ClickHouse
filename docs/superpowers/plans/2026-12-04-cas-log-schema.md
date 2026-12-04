# `system.cas_log`: typed columns instead of `outcome` words and the `detail` map: design and plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** every fact of a `system.cas_log` row is in a named, typed column; a reader selects on `event_type`,
`status` and `reason_code`; the text map `detail` and the 53 outcome words are gone.

**Architecture:** `Cas::CasEvent` gets typed fields and three enums. The one sink
(`ContentAddressedMetadataStorage::makeCasEventSink`) writes them to the new columns. The 72 producer sites move
file by file; a temporary bridge in the sink keeps every commit green and is removed in the last task. This is a
breaking change of the table, done at once: old column names are not kept.

**Tech stack:** C++, `SystemLog`, gtest, stateless and integration tests, Python (soak and yardstick readers).

**Spec:** this file, plus two inputs it makes binding:
- `docs/superpowers/specs/2026-12-03-cas-observability-appendices.md`, Appendix B (B.1 to B.8): columns, old
  columns, event types, statuses, `detail` keys, counters, array form, reason codes;
- `tmp/gc-bastille/review/observability/astra_caslog.findings.txt` (astra, 2026-12-04): where it differs from
  Appendix B, the review wins, with the exceptions of section [Decisions](#decisions).

Worktree: `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-observability`. `CAS/` below
is `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.

## Rules {#rules}

1. **One fact, one column.** No fact lives in two columns; no column holds two kinds of fact.
2. **Classification is `event_type` + `status` + `reason_code`.** `reason` is a fixed sentence for people, defined
   in one table next to the enums, never an interface. Runtime detail goes to `error`.
3. **`status`:** `Ok`: the operation `event_type` names was done. `Skipped`: not attempted, for the coded reason.
   `Conflict`: another actor's state prevented it. `Deferred`: not done now, will be retried without intervention.
   `Failed`: an error, including every established corruption.
4. **Missing values.** An identity that does not apply: empty string, 0, empty array. A measure that does not apply
   or is not known: `NULL`. Zero is a measured zero.
5. **Identity is complete.** A row with `manifest_id` has `namespace`. A row made inside a build has `build_id`. A
   row about a stored object has `object_version` when the code holds it.
6. **Names:** snake_case, unit suffix (`_bytes`, `_microseconds`), `_id` for identifiers, `_number` for ordinals,
   `PascalCase` enum values with the object first (`BlobWrite`, `PrecommitSkip`).
7. **Enum values have explicit permanent numbers.**

## Columns {#columns}

| # | Column | Type | Note |
|---|---|---|---|
| 1-4 | `hostname`, `event_date`, `event_time`, `event_time_microseconds` | as today | |
| 5-7 | `query_id` `String`, `thread_id` `UInt64`, `thread_name` `String` | | `thread_name` is new |
| 8 | `disk_name` | `LowCardinality(String)` | |
| 9 | `server_root_id` | `LowCardinality(String)` | the server that made the row; never the target |
| 10 | `event_type` | `Enum8` | Appendix B.3 with the renames below |
| 11 | `status` | `Enum8('Ok' = 1, 'Skipped' = 2, 'Conflict' = 3, 'Deferred' = 4, 'Failed' = 5)` | rule 3 |
| 12 | `reason_code` | `Enum8` | Appendix B.8 plus the codes below; `None` = 0 |
| 13-14 | `error_code` `Int32`, `error` `String` | | a diagnostic code, set on `Failed` and where a `Conflict` or finding has one; names as in `system.blob_storage_log` |
| 15 | `reason` | `LowCardinality(String)` | rule 2 |
| 16-18 | `database` `String`, `table` `String`, `table_uuid` `UUID` | | only if the sink can know them without new plumbing through `CAS/`; otherwise left out (task 1 decides and says) |
| 19 | `namespace` | `String` | |
| 20-21 | `ref_name`, `destination_ref_name` | `String` | the second only on `RefMove` |
| 22-23 | `manifest_id`, `old_manifest_id` | `String` | the canonical renderer of `CAS/Primitives/CasTypes.h:184`; identity is (`namespace`, `manifest_id`) |
| 24 | `blob_hash` | `String` | `<algorithm>:<hex>` |
| 25-26 | `object_version`, `old_object_version` | `String` | `<dialect>:<value>`; the version involved |
| 27 | `object_key` | `String` | store key; allowed next to `blob_hash` or `manifest_id` |
| 28 | `build_id` | `String` | 32 lowercase hex |
| 29 | `ref_log_id` | `String` | the renderer of `CasTypes.h:291` |
| 30 | `target_server_root_id` | `String` | |
| 31-32 | `writer_epoch`, `holder_writer_epoch` | `UInt64` | the epoch the operation claims or works in; the other holder's epoch on mount conflicts and reclaims |
| 33 | `namespace_life_id` | `String` | 32 lowercase hex |
| 34 | `round_number` | `UInt64` | 0 outside GC |
| 35 | `round_attempt_id` | `String` | joins `system.cas_gc_log`; format stated in the comment |
| 36 | `condemn_round_number` | `UInt64` | |
| 37 | `gc_generation` | `UInt64` | on the summary rows that have it (was a `counters` key) |
| 38-39 | `is_forced`, `is_baseline_absent` | `UInt8` | on `GCStateRebuild` (were `counters` keys) |
| 40-41 | `payload_bytes`, `stored_bytes` | `Nullable(UInt64)` | Appendix B.1 table "which size a row fills" |
| 42 | `duration_microseconds` | `Nullable(UInt64)` | |
| 43 | `attempts` | `Nullable(UInt64)` | a count; `NULL` when not counted |
| 44 | `remount_attempt_id` | `UInt64` | the ordinal of a remount, not a count |
| 45 | `blob_files` | `Nullable(UInt64)` | on `ManifestWrite`, `ManifestActivate`, `ManifestRelease`: files stored as blobs, full count |
| 46-47 | `blob_hashes` `Array(String)`, `blob_payload_bytes` `Array(UInt64)` | | same three types; at most `cas_log_max_manifest_entries` entries, cut together |
| 48 | `is_blob_list_truncated` | `UInt8` | 1 when the arrays were cut |
| 49-50 | `inline_files`, `inline_payload_bytes` | `Nullable(UInt64)` | same three types |
| 51 | `counters` | `Map(LowCardinality(String), UInt64)` | summary rows only; key names of Appendix B.6 with the renames of the review |

Equations, stated in the column comments: on a row with complete arrays `payload_bytes = arraySum(blob_payload_bytes)
+ inline_payload_bytes`; for a blob `stored_bytes = payload_bytes + header`; a manifest's `stored_bytes` is its
encoded body.

Renames against Appendix B (from the review): `round` to `round_number`; `round_id` to `round_attempt_id`;
`condemn_round` to `condemn_round_number`; `new_ref_name` to `destination_ref_name`; event types `DeadPrecommitSkip`
to `PrecommitSkip` (reason `WriterDead`), `PoolMemberRemovalStart` and `PoolMemberRemoval` to `PoolMemberRemoveStart`
and `PoolMemberRemove`; reason codes `Mint`, `Farewell`, `Vanished` to `SlotAbsent`, `CleanShutdown`, `ObjectAbsent`;
counter keys `namespaces` and `namespaces_clamped` to `namespaces_read` and `namespaces_held`,
`*_removed` of physical objects to `*_deleted`.

New reason codes (rule 2 of the review): fold holds `CheckpointInvalid`, `RefLogInvalid`, `ManifestMissing`,
`PrecommitManifestPending`; `VersionUnrecognized`; `NamespaceRemoved` on `BuildAbort`; mount conflicts
`ForeignHolder`, `NewerEpoch`.

## Decisions {#decisions}

| Decision | Why |
|---|---|
| No failure rows for writer operations (`BlobWrite`, `ManifestWrite`) | the failed statement's reason is in `system.query_log`; the docs say so. The observed-intent row (`blob_reuse_resurrect` today) is kept as its own type, since the write after it may not happen |
| Array cap: server setting `cas_log_max_manifest_entries`, default 10000 | a manifest may hold 1048576 entries (`CAS/Pool/CasPartWriteTxn.cpp:66`); the log queue is limited in rows, not bytes |
| `counters` stays a map | numeric, like `ProfileEvents`; three summary types; identities and flags moved out to columns 37 to 39 |
| The canonical id renderers are not changed | they are shared with relink tokens; the comment of each id column states its format |

## The site mapping comes first {#mapping}

Task 0 produces `tmp/gc-bastille/research/observability/CASLOG-SITE-MAP.tsv`: one line per producer site (72 today:
`grep -rn "CasEventType::" CAS/ | grep -v Primitives/CasEvent`), with the old type, outcome words and `detail` keys
the site can emit, and for each case the new `event_type`, `status`, `reason_code`, the `reason` sentence, and
every column it fills with the expression that fills it. The 17 sites the review names are mapped as the review
says. A site whose facts do not fit the columns is listed in a "does not fit" section instead of being forced. The
map is reviewed (sol) together with this plan before task 1. It is also the remap table for readers.

## Global constraints {#constraints}

- Allman braces; no `sleep`; comments only for a non-obvious reason; "exception", not "crash".
- Every commit builds and passes `CAS*` in `build`. Full gates (release, ASan + UBSan, Fast-test compile) at the end
  of tasks 1, 4 and 7.
- Commits: exact files; trailers by hand, no `-s`: `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>`
  then `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. No push.
- Docs headers carry explicit anchors. No invariant tags or function names in `reason` sentences or docs.

## Review focus {#review-focus}

1. A row made on a thread with no query (GC, renewer): `query_id` empty, `thread_name` set, no exception.
2. A manifest of more entries than the cap: arrays cut together, `blob_files` full, flag set, scalar sums complete.
3. Two rows about one operation that could contradict (`mount_conflict` and a terminal renewal row): one terminal
   row.
4. A table with the old columns on disk at upgrade: `SystemLog` renames it and creates the new one; no exception.
5. An event whose producer is disabled by `hasEventSink` false: no builder runs.

## Tasks {#tasks}

### Task 0: site map {#task-0}

- [ ] Write `CASLOG-SITE-MAP.tsv` as section [The site mapping](#mapping) says. No code change.

### Task 1: enums, struct, table, sink, bridge {#task-1}

**Files:** `CAS/Primitives/CasEvent.h`, `src/Interpreters/ContentAddressedLog.{h,cpp}`,
`CAS/ContentAddressedMetadataStorage.cpp` (`makeCasEventSink`), the setting, `src/Disks/tests/gtest_cas_log_schema.cpp`
(new).

**Interfaces:** produces `enum class CasEventStatus`, `enum class CasReasonCode`, the new `CasEventType` values next
to the old ones, the typed fields of `CasEvent`, `std::string_view casReasonSentence(type, status, reason_code)`.

- [ ] Tests first: the table has exactly the columns of [Columns](#columns) in order with their types; an event
  with every typed field set round-trips to a block; the array cap; missing-value rule per column kind; a bridged
  old event (old type, outcome word, `detail`) lands in the right `event_type` and `status` by the mapping tables
  of Appendix B.3 and B.4.
- [ ] Implement. The bridge maps an event that still uses old fields; it is marked for removal in task 7.
- [ ] Full gates. Commit: `Give system.cas_log typed columns`.

### Tasks 2 to 5: move the producers {#task-2-5}

One task and one commit per group, each with its unit tests moved to the typed fields in the same commit:
- Task 2: `CAS/Pool/CasPartWriteTxn.{h,cpp}`, `CAS/Pool/CasManifestReader.cpp`, `CAS/Parts/PartFolderAccess.cpp`,
  `CAS/Pool/CasRefLedger.cpp` (writer side).
- Task 3: `CAS/Gc/CasGc.cpp` (24 sites).
- Task 4: `CAS/Pool/CasServerRoot.cpp` (21 sites), `CAS/Pool/CasPool.cpp` (mount and remount); full gates.
- Task 5: `CAS/Tools/CasDecommission.cpp` and any site left.

Per task: follow the site map line by line; where the code disagrees with the map, stop and report; tests assert
`event_type`, `status`, `reason_code` and the filled columns, not `reason` text.

### Task 6: readers in the repository {#task-6}

- [ ] Stateless and integration tests that query `system.cas_log` (21 files under `tests/`), docs
  (`docs/en/operations/system-tables/cas_log.md` and the CAS operations pages), each moved by the site map.
- [ ] A list of readers outside this repository tree that must move with the change, with the lines: `utils/ca-soak`
  and `utils/cas-yardstick` of the `cas-gc-rebuild` worktree, the regression suite. They are changed in their own
  step, not here.

### Task 7: remove the bridge and the old fields {#task-7}

- [ ] Remove old fields of `CasEvent`, old enum values, the bridge and its tests. `grep` shows no reader of `outcome`,
  `detail`, `object_hash`, `token`, `at_version`, `gen` on events. Full gates. Commit: `Remove the old cas_log
  fields`.

## Revision 2: after the site map {#revision-2}

The site map exists: `tmp/gc-bastille/research/observability/CASLOG-SITE-MAP.tsv` (71 producer sites, 123 cases) and
`CASLOG-SITE-MAP.md`. It is binding for tasks 1 to 7: the `event_type` and `reason_code` lists of its sections
`{#event-types}` and `{#reason-codes}` are the enums, and each producer follows its lines. This section overrides
the text above where they differ.

**Columns: 48.** Removed: `database`, `table`, `table_uuid` (the sink cannot know them; the namespace already
names the table). Kept although rare: `gc_generation` (one type), `duration_microseconds` (one type; the source
clock has millisecond precision, stated in the comment).

**`round_attempt_id` needs plumbing.** It is a local of `CasGcScheduler::runRoundLogged`
(`CAS/Gc/CasGcScheduler.cpp:215`); `Gc` never receives it. Task 3 passes it into the round (a field of the round's
context that the GC event emitter reads), so every GC row carries it. `GCStateRebuild` has no attempt: empty.

**Reason codes: the map's list** (about 47 values). A (`event_type`, `status`) pair whose cases have different
sentences needs different codes, and the groups that grow are the ones an operator selects on: the reclaim cases,
remount verdicts, renewal failures, one code per hold reason. `ForeignWriter` merges into `ForeignHolder`.
`casReasonSentence` holds one sentence per (`event_type`, `status`, `reason_code`).

**Event types:** `RefResolve` is dropped (no site writes a failure row). The duplicate `standing` row is dropped
(it can contradict the `BlobDelete` result). 10 old cases write no row any more; the map lists them.
`live_double_start` is `Deferred`.

**`BlobWrite` has no `object_version`:** `CasRequests::publish` returns nothing, and the backend interface is not
changed for a log column. "Which insert wrote this blob" is answered by `blob_hash`, `build_id`, `query_id` and
time; which upload produced one exact version is not answerable. The docs say so.

**Cases that do not fit, decided:**

| Case | Decision |
|---|---|
| `PoolMemberRemove` when the member is not retired | `Failed`, `RetirementUnverified`, `error` = the report's warnings joined, `error_code` 0. The exception path writes the end row too (`Failed`, the exception's code) |
| `Failed` without an exception | `error_code` 0 is allowed on `Failed` when a `reason_code` other than `None` is set. `CORRUPTED_DATA` is synthesized only where corruption is established |
| A carried hold whose stored reason does not say which manifest was missing | `Deferred`, `ManifestMissing`; the detection row of the hold carries the exact class. The fold seal format is not changed |
| The remount `step` | prefix of `error`; no column |
| The holder's identity on a successful reclaim | not recorded. `Conflict` rows keep it in `error`; `holder_writer_epoch` keeps the epoch |

## Revision 3: after review round 1 {#revision-3}

Review: `tmp/gc-bastille/review/observability/sol_plan4a.findings.txt` (sol, REJECT, 12 MAJOR: 3 on the transition,
7 on lines of the site map, 2 on plumbing). This section overrides the text above where they differ. The site map
is corrected in place by the same findings.

### Transition {#r3-transition}

The bridge of revision 1 is replaced. Unit tests do not read the table: they receive `CasEvent` through
`CasEventSink` (`CAS/Primitives/CasEvent.h:76`) set by `Pool::setEventSink` (`CAS/Pool/CasPool.h:923`), for example
`src/Disks/tests/gtest_cas_event_log.cpp:208`. So:

- **Task 1** adds the typed fields, the three enums and a discriminator `bool is_typed` to `CasEvent`, and keeps
  every legacy field, legacy enum value and legacy rendering. The table gets the 48 columns. The sink writes a typed
  event from its typed fields. A legacy event is mapped by old type, outcome word and, where those do not separate
  the cases, an exact match of the legacy `reason` text (reclaim cases, `CAS/Pool/CasServerRoot.cpp:1120`;
  missing-manifest classes, `CAS/Gc/CasGc.cpp:3753`; manifest mismatches, `CAS/Pool/CasManifestReader.cpp:99`,
  `:118`); a column the legacy event never supplied stays at its missing value. Task 1 also rewrites every SQL test
  and doc query for the new column names and spellings (they break at once), keeping their meaning.
- **Tasks 2 to 5** move a group of producers to typed events together with the unit tests and callback hooks that
  assert on those producers, and the SQL tests whose meaning changes with them.
- **Task 6** is what remains of the readers: docs pages and the list of out-of-tree readers.
- **Task 7** removes legacy fields, values, the mapping and `is_typed`.

Upgrade needs nothing: `SystemLog` rotates a table of another structure to an unused `_N` name and creates the new
one (`src/Interpreters/SystemLog.cpp:866-992`); a later change of an `Enum8` list does the same.

### No builder runs when the log is off {#r3-gate}

Today `makeCasEventSink` returns a non-empty sink whenever a context exists, also when `cas_log` is disabled
(`CAS/ContentAddressedMetadataStorage.cpp:594`, `:611`), so builders run for nothing. Task 1 makes the sink empty
when the log is disabled, so `hasEventSink` is false and no event, array or sentence is built. The cap
`cas_log_max_manifest_entries` is read where the sink is made and handed to the producers through the same owner
that exposes `hasEventSink`.

### Arrays {#r3-arrays}

The cap applies to the number of blob entries, not to all entries (inline files are not in the arrays). The list
is at hand at `stageManifest` (`CAS/Pool/CasPartWriteTxn.cpp:784`, `body.entries`) and at the two GC transition
types (`CAS/Gc/CasGc.cpp:1817`). GC stages only the bounded summary for the later emit.

### `round_attempt_id` {#r3-attempt}

It enters at `CAS/Gc/CasGcScheduler.cpp:326`, passed to `Gc::runRegularRound` (`CAS/Gc/CasGc.cpp:876`) before the
lease work, as a field of an immutable per-invocation context. Workers capture it explicitly; no thread-local and
no shared `Pool` state. The baseline rebuild calls the emitting `foldManifestEdges` (`CasGc.cpp:5870`, `:5887`,
`:5943`) outside an attempt: those rows carry an empty `round_attempt_id` and `round_number` 0, and the column
comment says so.

### Names {#r3-names}

- `remount_attempt_id` becomes `remount_attempt_number` (rule 6: an ordinal).
- Rule 6 is made exact: `event_type` values put the object first and the action second (`BlobWrite`). `reason_code`
  values are conditions, not operations: a short PascalCase phrase that reads as "because ...", with the subject
  first where there is one (`WriterDead`, `ObjectAbsent`, `ManifestMissing`). The map's list is normalized to this
  before numbers are assigned; the normalized list is a section of `CASLOG-SITE-MAP.md`.
- A (`event_type`, `status`, `reason_code`) triple has exactly one sentence. Where two cases need different
  sentences they get different codes (`ReleasedManifestMissing` next to `ManifestMissing`).
- A value the map proposes without a producer today (`GCManifestBatch`, `ManifestUndecodable`) is listed with the
  site that will produce it and a test; otherwise it is not in the enum.
- `resolved_through` of fold holds is kept, in `ref_log_id` when it is a ref log position, else in `error`.

## Revision 4: one series, simple transition {#revision-4}

Owner's decision (2026-12-04): do the step as one piece and do not complicate the transition. Review round 2:
`tmp/gc-bastille/review/observability/sol_plan4a_r2.findings.txt` (REJECT; its two findings on the transition are
answered by dropping the requirement behind them, the other three are taken). This section overrides revisions 1
to 3 where they differ. No further plan review; the series gets one code review at its end.

### Transition {#r4-transition}

- **Only the end of the series must be exact.** Each commit builds and passes `CAS*`. SQL and integration tests
  and the docs must be right at the last commit.
- **Legacy mapping is coarse and dumb.** While a producer is not migrated, the sink fills `event_type` by a fixed
  table from the old type, `status` from the old outcome word, `reason_code` = `None`, the old `reason` text into
  `reason`, and the identity and measure columns it can copy directly. No text matching, no producer
  discriminators, no fixtures for the mapping. It is deleted in the last task with the legacy fields.
- **`CasEvent` keeps `is_typed`** until then, so unit tests of unmigrated producers keep their assertions.
- **Order:** task 1 schema, enums, sink, coarse mapping, SQL tests renamed; tasks 2 to 5 producers by group
  (writer, GC, mount, tools) with their unit tests; task 6 integration tests and docs; task 7 removal.

### Map corrections from round 2 {#r4-map}

Binding over the lines of `CASLOG-SITE-MAP.tsv`:

- **No row on a no-op path.** `precommitAdd` and `promote` return empty operations when the manifest is already
  committed; `appendRefOps` then returns an existing high-water mark (`CAS/Pool/CasRefLedger.cpp:4075`). Lines 21
  and 23: no row then.
- **A delete that was sent and answered "gone" is `Ok` / `ObjectAbsent`.** `Skipped` / `ObjectAbsent` is only for
  absence found before a delete is sent. Lines 85 and 103; line 103 splits in two.
- **Baseline rebuild writes no `ManifestActivate` rows**; `GCStateRebuild` stays. Line 105.
- **Event type names:** `BlobHeaderInvalid` becomes `BlobHeaderValidate`, `ForeignInterference` becomes
  `ForeignInterferenceDetect`.
- **Mount forwarders:** done in `dfc51e519786`.

### Facts that tests read stay {#r4-test-facts}

`tests/integration/test_cas_mount_renewal_retry/test.py:222`, `:558` read `seq` and `write_attempt_id`;
`test_gcs_live/test.py:1255` reads `transport`. A fact an existing test asserts on is kept as a typed column
(named by rule 6); it is not dropped to make the schema smaller. The implementer of task 1 greps every reader of
`detail[...]` in `tests/` and `utils/` (untruncated) and lists each key with its new column in the report.
