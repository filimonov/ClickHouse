# CAS pool statistics implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every server of a pool shows pool-wide gauges (namespaces by state, server roots, ref log objects, the
deletion backlog in blobs and bytes with its age, referenced blobs and references) from a small object the GC leader
writes with each fold, and the result of the last local `fsck`.

**Architecture:** The leader writes an immutable `gc/gen/<generation>/attempt/<attempt>/fold_stats.zst` right after
the fold seal: a head line and one line per GC shard. The object is bound to the seal by generation, attempt and the
seal checksum, and is published (to metrics and `system.cas_gc`) only after `gc/state` adopts that pair. Followers
read the head on a change of the adopted pair. Statistics never fail or delay a round. The fold's own logic, the
runs and the seal are not changed.

**Tech stack:** C++ (`CAS/Gc`, `CAS/Formats`, `src/Interpreters/ServerAsynchronousMetrics.cpp`,
`src/Storages/System/StorageSystemCasGc.cpp`), gtest, stateless and integration tests, docs.

**Spec:** `docs/superpowers/specs/2026-12-04-cas-pool-statistics-design.md`. Its sections "Changes after review" and
"Decision" override the text above them, "Decision" last. Not implemented from the spec: per-life lines, the
membership contract, the six manifest sums, `CASNamespacesWithoutStatistics`.

Worktree: `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-observability`. `CAS/` is
`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.

## Global constraints {#constraints}

- **A round never fails, retries or waits because of statistics.** Every statistics error (encode over the cap,
  failed `PUT` or `GET`, undecodable or foreign object) is logged once and leaves the values unknown.
- **Unknown is never 0.** An unknown value has no metric and is `NULL` in `system.cas_gc`.
- **No new `LIST`, no new deleter, no baseline pass.** Requests added: 1 `PUT` per folding round; 1 `GET` of the
  object at a leader's first fold after start, takeover or identity mismatch; for a follower 1 `GET` of the object
  and at most 1 `GET` of the seal per change of the adopted pair.
- **Runs, seal, `gc/state`, ref logs: bytes unchanged.** The only new object is `fold_stats`; builds without this
  change never read its key and delete it with the generation prefix.
- **Published only after the commit.** A candidate of a round that lost the `gc/state` replacement is dropped.
- **Identity:** a snapshot is used iff generation, attempt and seal checksum match the adopted seal. A follower
  checks all three. A head-only snapshot never continues a fold.
- Reducer counts are per GC shard; a carried shard keeps its line; one unknown shard hides the pool totals.
- Enum and format ids explicit; codec reads with `skipUnknown`; 64-bit values as decimal strings.
- Allman braces; no `sleep`; comments only for a non-obvious reason; unit-test names start with `CAS`.
- Gates on the exact tree: `CAS*` in `build` and `build_asan` (filter exactly `CAS*`), Fast-test compile in
  `build_fast`; `ninja` without `-j`; logs in the build directory; one build at a time.
- Commits: exact files; trailers by hand, copied literally, no `-s`:
  `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>` then
  `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. No push.
- Docs: new pages carry frontmatter; every header has an explicit `{#anchor}`.

## Metrics {#metrics}

Asynchronous metrics, `_<disk>` suffix, absent when unknown:

| Metric | Source |
|---|---|
| `CASNamespacesLive`, `CASNamespacesCreating`, `CASNamespacesRemoving`, `CASNamespacesStuckRemoving`, `CASNamespacesHeld` | head |
| `CASServerRootsLive`, `CASServerRootsFenced` | head |
| `CASRefLogObjects` | head |
| `CASBlobsCondemned`, `CASBlobsCondemnedBytes`, `CASBlobsCondemnedOldestAgeRounds` | head |
| `CASBlobsReferenced`, `CASBlobReferences` | head totals of the shard lines |
| `CASPoolStatisticsGeneration`, `CASPoolStatisticsAgeSeconds` | head |
| `CASGCLastRoundDurationSeconds` | this server, not the object |
| `CASFsck<Field>` per field of the `fsck` field table, plus `CASFsckAgeSeconds` | last `fsck` on this server; lost at restart |

Removed: `CASGCPendingReclaim_<disk>` (readers move to `CASBlobsCondemned`).

## Review focus {#review-focus}

1. A leader that lost the lease and regained it after another leader folded: it must not reuse its held snapshot.
2. The commit's answer is lost but the commit landed, against a refused commit: published in the first case only.
3. A foreign or undecodable body at the statistics key, and a failed `PUT`: the round commits, values unknown,
   the next fold writes a full object.
4. A server without this change leads a round between two rounds of new servers: 404, tier A complete in the next
   round, reducer counts return shard by shard, no exception.
5. A follower during a generation change: never shows a head bound to another seal; shows nothing after a 404.

## Tasks {#tasks}

### Task 1: format, layout and the pure statistics module {#task-1}

**Files:**
- Create: `CAS/Formats/CasFoldStatsFormat.{h,cpp}`, `CAS/Gc/CasGcStatistics.{h,cpp}`,
  `src/Disks/tests/gtest_cas_fold_stats_format.cpp`, `src/Disks/tests/gtest_cas_gc_statistics.cpp`
- Modify: `CAS/Formats/CasFormat.{h,cpp}` (format id 27 `cas_fold_stats`, caps of `cas_fold_seal`),
  `CAS/Formats/CasLayout.h` (`foldStatsKey(generation, attempt)`), `CAS/Tools/CasInspect.cpp` (decoder)

**Interfaces (produced):**
- `struct FoldStatsHead` (identity: `generation`, `attempt`, `seal_checksum`; `round`, `written_at_ms`, `gc_id`,
  `server_root_id`; every count as `std::optional<UInt64>`), `struct FoldStatsShard { UInt64 shard;
  std::optional<UInt64> blobs_referenced, blob_references; }`, `struct FoldStats { head; shards; bool is_complete; }`.
- `String encodeFoldStats(const FoldStats &)` (throws over the cap), `FoldStats decodeFoldStats(std::string_view)`,
  `FoldStatsHead decodeFoldStatsHead(std::string_view)` (stops at `head_end`).
- `bool isBoundTo(const FoldStatsHead &, UInt64 generation, UInt64 attempt, const Checksum & seal_checksum)`;
  `FoldStats continueFrom(const FoldStats * parent, ...)` merging carried shards; totals hidden when a shard is
  unknown. No I/O in this module.

- [ ] Tests first: round trip; unknown key skipped on every line; missing field is `nullopt`; caps refuse; head-only
  decode; identity matrix (each of the three fields wrong); carried shard keeps values; one unknown shard hides
  totals; a shard with no run is zero; widest shard line measured through the encoder; `cas-inspect` prints the object.
- [ ] Implement. Gates in `build`. Commit: `Add the CAS fold statistics object format`.

### Task 2: the round writes, adopts and publishes it {#task-2}

**Files:** `CAS/Gc/CasGc.{h,cpp}` (phase `WritePoolStatistics` after `fold`, tier A values from what the round holds,
candidate / held snapshot, load at first fold, publication after the `gc/state` replacement), `CAS/Gc/CasBlobInDegree.{h,cpp}`
(per-shard `blobs_referenced`, `blob_references` out of the reduce, no change to run bytes),
`CAS/Gc/CasGcScheduler.*` and the live-state struct (held head for readers; follower read on a change of the adopted
pair, with the seal checksum), `CAS/Gc/CasGcPhaseNames.h`, `src/Interpreters/ContentAddressedGarbageCollectionLog.cpp`
only if a phase key list lives there; gtests.

- [ ] Tests first (spec tests 1, 3, 4, 5, 7, 8, 13, 15, 16, 17, 19, 20, 21, 23 as far as they concern tier A and the
  reducer counts, and the review-focus cases): values equal counts made by the test; leader change and restart;
  regained lease; lost commit and lost answer; failed `PUT`; foreign body; deferred round writes nothing; `REBUILD`
  leaves statistics unknown; prune leaves no object; run bytes of a round are identical with and without the
  change (golden); `gc_shards` > 1.
- [ ] Implement. `PhaseFinish` row of `WritePoolStatistics` with `phase_metrics`: `statistics_bytes`,
  `is_statistics_written`, `is_parent_statistics_loaded`, `gc_shards_without_counts`.
- [ ] Gates in `build` and `build_asan`. Commit: `Write and adopt pool statistics with each CAS GC fold`.

### Task 3: surfaces {#task-3}

**Files:** `src/Interpreters/ServerAsynchronousMetrics.cpp`, `src/Storages/System/StorageSystemCasGc.cpp`
(`leader_server_root_id`, `statistics_generation`, `statistics_time`, one typed `Nullable(UInt64)` column per head
count), `CAS/ContentAddressedMetadataStorage.cpp` (`runFsckNow` keeps the last report for `CASFsck*`), docs
(`docs/en/operations/system-tables/cas_gc.md`, the monitoring page, the metrics list, the migration page for
`CASGCPendingReclaim`), stateless and integration tests.

- [ ] Tests first: metrics absent before the first fold and after a 404, present after; follower shows the adopted
  values (integration, two servers on one pool); `NULL` columns for unknown; `CASFsck*` absent before a run, present
  after, absent after restart; `CASGCPendingReclaim_<disk>` gone and `05010_cas_gc_health` reads `CASBlobsCondemned`;
  mixed-version test (old image adopts a generation with the object; new adopts one without).
- [ ] Implement; docs with one line per metric (what is counted, at which cut, when absent).
- [ ] Full gates: `build`, `build_asan`, `build_fast`; stateless (CAS lane); integration.
- [ ] Commit: `Publish CAS pool statistics as metrics and in system.cas_gc`.

### Task 4: tooling {#task-4}

- [ ] `utils/cas-grafana`, `utils/ca-soak`, `utils/cas-yardstick` in the tooling worktree: readers of
  `CASGCPendingReclaim`; a pool panel from the new metrics; tool tests pass; queries proven on a stand server
  (ports 19381-19383).
