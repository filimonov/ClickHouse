# Rebuild follow-up: fact census at `74746eea3555` (`antalya-26.8` head)

Read-only census. Every code line number is from `74746eea3555`, read with `git show 74746eea3555:<path>` / `git grep 74746eea3555`.
Abbreviation: `CA/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. `docs/` = `docs/en/antalya/cas/` at the same commit.
Labels: **CODE/TEST** opens a fix round; **PROSE** goes to `deferred-docs-fixes.md`, graded FALSE or IMPRECISE.

## Verdict in one screen

| # | Finding | Label |
|---|---|---|
| 1a | `ownerChangesAbove` (`CA/Gc/CasGc.cpp` ~6735-6815) wraps STORE reads and DECODE in one try; its catch turns any `isMalformedStoredRecordError` except UFV into `nullopt` -> `rebuild_at_chain_end` -> commit. A store-layer `CORRUPTED_DATA` (`CasRequests::mint`, `ObjectStorageBackend::emuMintToken`) therefore moves a life to its chain end and commits `gc/state`. Confirmed. | CODE |
| 1b | `resolveRefCursorSuccessor` maps an undecodable record (UFV included) at the cursor or at an epoch head to `Hold`; `ownerChangesAbove` maps `Hold` to chain end + commit. A newer-format record AT the cursor or AT `{epoch,1}` therefore does not fail the rebuild. Confirmed. | CODE |
| 1c | `rebuildBaselineBody` manifest catch (`decodeFoldedManifest`, `RemovedAfterCursor`, ~7491-7504) sends `blobHashAlgoFromWord`'s unknown-word `CORRUPTED_DATA` (a future algorithm, not bad bytes) to chain end. Sibling not in the review (CAS-649). | CODE |
| 1d | fsck `walkRefStream` catch (`CA/Tools/CasFsck.cpp:555`) records a store-layer `CORRUPTED_DATA` as `namespaces_chain_broken` (hard finding). Sibling not in the review. | CODE |
| 1T | No test injects a store-layer `CORRUPTED_DATA` into the rebuild walk. `RecordAfterTheCursorInANewerFormatFailsTheRebuild` plants UFV at `{epoch, cursor+1}` (same epoch), the one case the `ownerChangesAbove` catch rethrows; it never reaches the `Hold` path of 1b. | TEST |
| 2 | A `candidate` row (no intent) whose manifest is already deleted is picked up by nobody after a rebuild. Documented in `monitoring.md`; not a regression. | CODE (known, documented) |
| 3 | REBUILD holds `gc_round_mutex`; RUN holds `gc_scheduler_mutex` waiting for it; START holds `lifecycle_mutex` waiting for `gc_scheduler_mutex`; STOP waits for `lifecycle_mutex` before `requestStop`. The rebuild has no time bound. Confirmed in code; the existing test covers REBUILD+RUN+STOP only. | CODE + TEST |
| 4 | 12 bare `argMax` over `Nullable(UInt64)` remain in SQL dashboards after PR 3166 (10 in gc.json panel 25, 2 in overview.json panel 30). PR 3166 fixed the PromQL disk-label point. `cas-alerts-prometheus.yml` still uses global `scalar(max(...))`. | CODE |
| 5 | A queued rebuild is dropped silently on STOP, teardown, terminal pool and on a returned (not thrown) refusal; `the request is dropped` is logged only for a thrown non-stop failure. No `system.cas_gc` field shows a queued request. | CODE |
| P1 | `debugging.md:594-596` "A failed store read does not move a table to the end of its chain ... same for a record in a newer format" | PROSE FALSE |
| P2 | `debugging.md:541-547` "lost on STOP, on a restart and when its round fails; the server log then says `the request is dropped`" | PROSE IMPRECISE |
| P3 | `monitoring.md:494-497` "A `candidate` ... is found by neither sweep" | PROSE IMPRECISE |
| P4 | `garbage-collection.md:1468` "It has no time limit; `SYSTEM CAS GC STOP` stops it." | PROSE IMPRECISE |
| P5 | `CasGcScheduler.cpp:286` and ~20 doc sites: "run the command where `is_leader` is 1" | PROSE IMPRECISE |
| M1 | `planOwnerReads` call (~7470) copies `owners_at_cursor`; `std::move` is safe. | CODE (minor) |
| M2 | `test_gc_rebuild_round_on_two_servers` asserts only some overlap of follower `NewPart` times with a leader phase window plus a 20 ms margin; no synchronization point. | TEST |

---

## 1a. Malformed-record catches in the rebuild path and fsck

### The predicate

- Definition: `CA/Backend/CasRequests.h:71-79`, `isMalformedStoredRecordError(int)` and `(const Exception &)`.
  Codes: `CORRUPTED_DATA`, `UNKNOWN_FORMAT_VERSION`, `CANNOT_PARSE_ESCAPE_SEQUENCE`, `TOO_DEEP_RECURSION`.
  Comment: "A GC decode of a stored ref log or manifest failed because the bytes are malformed." The predicate checks only the code; nothing makes the "GC decode" part true.
- Callers (untruncated `git grep`, complete):

| Site | Function | What the try covers | Catch path | Commits `gc/state`? |
|---|---|---|---|---|
| `CA/Gc/CasGc.cpp:3062` | `classifyPlannedRecord` (via `planRefStops`) | decode only | malformed -> `Kind::End`, no stop; later recovery walk re-decodes and throws | no (rebuild fails) |
| `CasGc.cpp:4046` | `fold` / `hintManifestsAhead` | decode only | sets `scan_stop_at` | fold round, not rebuild |
| `CasGc.cpp:4404` | `fold` / `hold_or_rethrow` | walk incl. reads | namespace held | fold round; hold, not progress |
| `CasGc.cpp:6812` | `ownerChangesAbove` | **store reads + decode** (see below) | non-UFV malformed -> `why`, `nullopt` -> `rebuild_at_chain_end` | **yes** |
| `CasGc.cpp:7019` | `rebuildBaselineBody` / `read_prior_seal` | `decodeFoldSeal` only (read outside) | `rethrowIfStoppedOwnersFailure`; UFV rethrown; else CORRUPTED_DATA "undecodable" refusal | no |
| `CasGc.cpp:7040` | `rebuildBaselineBody` `gc/state` decode | `decodeGcState` only (read outside) | `without_lease`, `lost_state_token`, `state_decode_error` (scenario a) | yes, by design |
| `CasGc.cpp:7499` | `rebuildBaselineBody` manifest of `RemovedAfterCursor` | `decodeFoldedManifest` only (`takeRead` outside) | non-UFV malformed -> `unusable` -> `rebuild_at_chain_end` | **yes** (1c) |
| `CA/Gc/CasGcScheduler.cpp:269` | `queueRebuild` | `gc/state` decode | refusal text | no |
| `CA/Gc/CasOrphanManifestSweep.cpp:974` | `planManifestCursorPage` | decode only | retained, counted | no deletion |
| `CA/Ref/CasRefProtocol.cpp:1075` | `resolveRefCursorSuccessor` / `read_record` | decode only (`op.read` outside) | `nullopt` + `undecodable` -> `Hold` | via 1b |
| `src/Disks/tests/gtest_cas_decode_errors.cpp:126-132` | test `OnlyBadBytesCountAsAMalformedStoredRecord` | code table only | - | - |

### `ownerChangesAbove` (`CasGc.cpp` ~6735-6815) — CODE

- One try covers `resolveRefCursorSuccessor` and the whole `walkRefChain`: the store reads (`op.read`, `reader->take`), decode, `validateRefChainLink`, the `fail()` chain-structure throws, the visitor's `manifestEdgesOfTxn`, and `throw_if_stopped`.
- Catch: `if (!isMalformedStoredRecordError(e) || e.code() == UNKNOWN_FORMAT_VERSION) throw; why = e.message(); return std::nullopt;`
- Origin: `ckpt_token = nullopt`, `old_frontier = grounding.committed_through`, `fixed_end = replay_stop`. With no `ckpt_token`, `walkRefChain`'s decode catch (`CasRefProtocol.cpp:998`) rethrows rather than restarting, so every malformed throw reaches this catch.
- Non-empty `why` -> caller (~7427-7450) -> `rebuild_at_chain_end` (~7419-7426): `LOG_WARNING "... is rebuilt at the end of its ref chain, so the parts removed after its fold cursor ... are not reclaimed"`, `window.reset()`, `owners_at_cursor.clear()`; the round goes on to `op.replace(layout.gcStateKey(), ...)`.
- Other `nullopt` exits of the same function: `Hold` -> "no successor of the cursor is provable"; `Terminal` with a mismatching replay; walk end differing from the replay.

### Throw sites of the two codes on the rebuild's read path

| Layer | Site | Code | Message | Reached by rebuild read? |
|---|---|---|---|---|
| store | `CA/Backend/CasRequests.cpp:413-419` `CasRequests::mint` | CORRUPTED_DATA | "the store answered for '{}' with a value '{}' that is not a valid incarnation" | yes: `CasOperation::readUnder` :775, `headUnder` :786, `listUnder` :802 |
| store | `CA/Backend/CasObjectStorageBackend.cpp:531` `emuMintToken` | CORRUPTED_DATA | "reports no etag" | yes: `emuObserveToken` :511-514, `readUnder` :576+, `listUnder` :1093 |
| store (write path only) | `CasBackend.h:164,193`, `CasObjectStorageBackend.cpp:859`, `CasInMemoryBackend.cpp:201` | CORRUPTED_DATA | publish-side | no |
| store (not in predicate) | `S3ObjectStorage::readSmallObjectAndGetObjectMetadata` | CANNOT_READ_ALL_DATA | identity change | n/a |
| decode | `CA/Formats/CasFormat.cpp:111` `checkCompatibility` | UFV | "object requires reader generation {} but this build supports at most {}" | yes (every object header) |
| decode | `CasTextFormat.cpp:338` (`skipUnknown` on `!`-key) | UFV | unknown mandatory key | yes |
| decode | `CasGcStateFormat.cpp:69`; `CasPoolMetaFormat.cpp:117,170,185` | UFV | header below 4 / pool meta | `gc/state`, pool meta |
| decode | `CasRefProtocol.cpp:91` `refChainSuccessor`, :103 `refEpochTransitionOf`, :114/120/124 `validateRefChainLink`, :936 `walkRefChain::fail`, :292-715 `RefTableState` apply/replay, :815 `manifestEdgesOfTxn`, :1142-1209 `readCheckpointSnapshotBase` | CORRUPTED_DATA | structure / link | yes |
| decode | `CasCodecUtil.h:40,58,96,110,114`; `CasEnumWireTable.h:69` ("unknown word", via `blobHashAlgoFromWord`) | CORRUPTED_DATA | codec | yes; :69 is a FUTURE value, not bad bytes (1c) |
| decode | `CasGc.cpp` `decodeFoldedManifest` (~2554-2565) | CORRUPTED_DATA | body ref / namespace mismatch | yes |
| decode | `CasRefLogFormat.cpp` (28 CORRUPTED_DATA sites with `CasFormat.cpp`) | CORRUPTED_DATA | record body | yes |

### Store failure vs decode failure

- No exception type, code or flag separates them. Both layers throw `DB::Exception` with `CORRUPTED_DATA`.
- `isStoreAnswer` (`CasRequests.cpp:322-326`) excludes `isDeterministicLocalFailure` codes (:257-261, which include CORRUPTED_DATA), so `classifyReadFault` (:660-673) returns `Propagate` for a mint failure: not retried, and indistinguishable from a decode failure at the catch.
- The only separation in the tree is structural: put the read outside the try. Done at 7019, 7040, 7499 (`takeRead` outside), 1075, 3062, 974. Not done in `ownerChangesAbove`, where the walk interleaves reads and decodes.
- Read-ahead workers (`CA/Gc/CasGcReadAhead.cpp:79-91`) forward any exception through the promise; a store error from a worker surfaces at `takeRead` with its original code.

### Other rebuild sub-steps

- `planRefStops` (`CasGc.cpp:3113-3213`): malformed body -> `Kind::End`, no stop; the recovery walk decodes the same body and throws -> rebuild fails, nothing committed.
- `recoverRefTableDetailedFromAuthorityBounded` (`CasRefProtocol.cpp:1232-1310`): CORRUPTED_DATA with a moved ckpt -> `BaseMoved`, restart (`restartsOnMovedBase` / `failureJudgedAgainstCkpt` :135-146 test only `== CORRUPTED_DATA`); after `kRefReadOnlyRecoveryMaxRestarts` -> `throwCasRequestRetryLater`. No commit.
- Undecodable checkpoint in the rebuild throws CORRUPTED_DATA (~7345). No commit.
- Absent manifest of a part removed after the cursor (~7535) -> `unusable` -> chain end + commit. Not a decode error; listed because it shares the exit.

### fsck (`CA/Tools/CasFsck.cpp`) — read-only, never writes `gc/state`

| Site | Covers | Catch path |
|---|---|---|
| :294 | `recoverLateRefTable` | namespace unchecked |
| :369 | late blob recheck | unchecked, returns true (conservative) |
| :424 | late manifest recheck | returns true, no record |
| :555 | `walkRefStream` (reads + decode) | `record_failure(e.code()==CORRUPTED_DATA)` -> `recordChainBroken`. **Store-layer CORRUPTED_DATA becomes a false `namespaces_chain_broken` hard finding** (1d, CODE) |
| :714 | intent read | IntentUnread |
| :798 | `requireGenerationFourGcState` | UFV -> refused |
| :835 | seal decode (read outside) | CORRUPTED_DATA only -> refusal |
| :995 | `checkPendingRow` | IntentUnread |
| :1113 | creator slot | - |
| :1134, :1192, :1215 | life_index / key parse | local CORRUPTED_DATA -> lifeless keys |
| :1394 | per namespace | unchecked |
| :1693 | manifest decode | CORRUPTED_DATA or UFV -> stale-edge check abandoned |
| :2137 | deadline | - |
| :51 | `rethrowIfNotAboutTheNamespace` helper | - |

## 1b. `resolveRefCursorSuccessor` (`CA/Ref/CasRefProtocol.cpp:1038-1134`)

- `read_record` (:1075) catches every malformed decode error, **UFV included**, returns `nullopt`, sets `undecodable`. That leads to `hold(...)` for (a) the record at the cursor when the cursor is at or above the snapshot and (b) the epoch head `{epoch,1}` read in the back-chain.
- `refChainSuccessor` on the cursor record runs outside the try; its CORRUPTED_DATA propagates.
- Declaration `CasRefProtocol.h:814-837`: "Anything it cannot prove is `Hold`."

| Caller | `Key` | `Terminal` | `Hold` |
|---|---|---|---|
| fold, `CasGc.cpp:4222` | `expected` successor | `frontier_proven` | `hold(s, label_after(cursor), HoldReason::UnconsumedSealCrossing, ...)`; namespace waits, no progress |
| orphan sweep, `CasOrphanManifestSweep.cpp:322` | proceed | true only if ckpt did not move | `LOG_DEBUG`, `protection.unfinished = true`, return false; nothing deleted |
| **rebuild**, `ownerChangesAbove` ~6759 | walk | replay check | **`nullopt` "no successor of the cursor is provable" -> chain end -> commit** |

- Fold and sweep treat `Hold` as "wait". The rebuild alone treats it as "give up on the window and commit".
- Other shared wait statuses the rebuild maps to chain end: `Terminal` with a mismatching replay; walk end differing from the replay (`ownerChangesAbove`); `checkpoint` absent ("the life has no checkpoint", ~7431); `owners_at_cursor` count outside 0..1 (~7444). Fold has no counterpart that commits for these.
- Tests: `gtest_cas_decode_errors.cpp:137-163` `AMemoryLimitWhileResolvingACursorPropagatesInsteadOfHolding` (pins Hold for bad bytes at the cursor, and MEMORY_LIMIT propagation); `gtest_cas_ref_protocol.cpp:597-681` `CASRefCursorSuccessor.*` (kinds, back-chain, backlink hold). None pins UFV -> Hold, none drives the rebuild through Hold.
- TEST (1T): `gtest_cas_gc_pool_statistics.cpp:4178` `RecordAfterTheCursorInANewerFormatFailsTheRebuild` rewrites `{cursor.writer_epoch, cursor.ref_sequence + 1}` to `G_BUILD + 1`: same epoch, after the cursor, read by the walk, rethrown by the `ownerChangesAbove` UFV exception. It would still pass if UFV at the cursor or at an epoch head went to chain end (it does). `:4087` `RemovedPartWhoseManifestCannotBeReadNowFailsTheRebuild` and `gtest_cas_gc_rebuild_round.cpp:1170` `UnreadableRecordAboveTheCursorRebuildsThatLifeAtTheChainEnd` exist; no test injects a store-layer CORRUPTED_DATA (mint / no-etag) into the walk.

## 2. Blob states at rebuild time

The rebuild (`rebuildBaselineBody`) writes a new seal: `ref_lives = rebuild_walk_plan.successorFoldStates()`, `blob_target_runs` = its own edge-only runs, `condemned_summary[shard] = CondemnedSummary{}` for every shard, `intent_sweep_cursor = ""`, `manifest_sweep_cursor = ""`, `orphan_manifest_sweep_completed_at_ms = 0`, statistics `blobs_condemned = 0`. Code comment: "A REBUILD CONDEMNS NOTHING ... a blob whose manifest no longer exists anywhere is unreclaimable."

| State before rebuild | After rebuild | Picked up by | Site |
|---|---|---|---|
| Referenced (live edge) | edge recounted | rebuild itself | `rebuildBaselineBody` edge runs |
| `pending(t)` / `standing(t)`, intent exists | row dropped, intent stays | intent sweep from `""` -> nomination -> `adoptOrphan` (HEAD Same -> `candidate(t)`; Absent/Other -> `standing`) | fold `CasGc.cpp:5271-5300`; `CasBlobInDegree.cpp:847-882`; merged only when `nominations_due` (every `gc_fold_max_defer_rounds+1` rounds) or the shard merges anyway (`CasGc.cpp:5437-5449`) |
| `candidate(t)` (no intent), manifest still present (deletion suppressed or not yet due) | row dropped | orphan-manifest sweep from `""` once the manifest is eligible; source retirement on a blob with no prior edge -> `cur_touched` -> `fresh_transition` (`CasBlobInDegree.cpp:993`) -> intent create | `CasOrphanManifestSweep.cpp`; eligibility rule taken from docs, not traced |
| `candidate(t)` (no intent), manifest already deleted | row dropped | **nobody** (until a later part references the blob again) | review case; `monitoring.md:494-497`; CAS-33.3 |
| Zero marker (`RunMarker::Zero`, no row, no intent), manifest gone | marker not carried (dropped on carry-forward, `CasRecordStreamFormat.h:23-27`) and rebuild writes none | **nobody, as far as traced** | `CasBlobInDegree.cpp:904,1030` (`resolveFresh` emits `WithoutRow{zeroMarker}` when no row and no nomination) |
| Removed after the cursor of a life sent to chain end (1a/1b/1c) | no removal edge applied, manifest not deleted | orphan-manifest sweep once eligible | `rebuild_at_chain_end` log "not reclaimed" |
| Unowned alive manifest | edges kept (over-protection) | - | `CASGCRebuild.UnownedAliveManifestOverProtected` (CAS-145) |

Docs before a planned rebuild:
- `monitoring.md:494-497`: "Before a planned rebuild, let regular rounds run until `CASPoolBlobsCondemnedOldestAgeRounds` has no value."
- `monitoring.md:515` (upgrade): "drain the candidates first"; the rebuild is recommended to initialize the figures after an upgrade.
- `debugging.md:610-611`: "It drops every condemned row ... Deletion intents stay. The intent sweep and the orphan manifest sweep start from the beginning."
- PROSE P3 IMPRECISE: "found by neither sweep" holds only when the manifest is already gone; with the manifest present, the orphan sweep finds it.
- Note: `CASPoolBlobsCondemnedOldestAgeRounds` is built from `oldest_nonpending_condemn_round` (`CondemnedSummary`, `CasFoldSealFormat.h:174-180`), i.e. non-pending rows = the no-intent candidates. The named metric matches the at-risk state; not traced whether a zero marker contributes to it (it has no row, so likely not).

## 3. Locks, stop and cancellation

Documented order (`ContentAddressedMetadataStorage.h:774-789`): `lifecycle_mutex` -> `gc_scheduler_mutex` -> `pointer_mutex`. Scheduler (`CasGcScheduler`): `threads_mutex`, `mutex`, `gc_round_mutex`, `terminal_exit_mutex`.

| Entry | Locks held, in order | Waits for while holding |
|---|---|---|
| `runGarbageCollectionRoundNow` (`ContentAddressedMetadataStorage.cpp:670-716`, RUN) | `gc_scheduler_mutex` for the whole round (pointer briefly) | `gc_round_mutex` in `runOneRoundNow` (`CasGcScheduler.cpp:708-717`), i.e. a running scheduled or REBUILD round |
| `runOneGcRoundForTest` (:371) | same | same |
| `queueGcRebuild` (:718-741, REBUILD) | `gc_scheduler_mutex`, then pointer | a STORE READ of `gc/state` inside `queueRebuild` (`CasGcScheduler.cpp:249-300`) |
| scheduler `loop` tick (:719-949) | `gc_round_mutex` for the tick | the round (rebuild included) |
| `gcStop` (:1177-1222, STOP) | `lifecycle_mutex` -> pointer snapshot -> `requestStop()` (:1198) -> `gc_scheduler_mutex` -> pointer -> `stop()` (joins) | `lifecycle_mutex` BEFORE signalling; then `gc_scheduler_mutex` (held by a RUN) |
| `gcStart` (:1224-1267, START) | `lifecycle_mutex` -> `gc_scheduler_mutex` -> pointer -> `start()` (`threads_mutex`, joins old loop thread) | `gc_scheduler_mutex` (held by a RUN or REBUILD queueing) |
| `runFsckNow` (:1269) | `lifecycle_mutex` for the whole scan | the scan; STOP and START wait behind a running FSCK |
| `forgetDisk` (:1128-1175) | `lifecycle` -> `gc_scheduler` -> pointer -> `scheduler->stop()` inside `pool->forgetDisk` | `gc_scheduler_mutex` before any signal |
| `shutdown` (:1024-1040) | pointer briefly; `beginTeardown()` first; then `gc_scheduler_mutex`; `stopAndDrainForTeardown` (:1042) moves the scheduler out under pointer, calls `stop()` outside | `gc_scheduler_mutex` (after teardown is signalled) |
| `startup` (:980-1022) | creates and starts the scheduler, publishes under pointer | - |
| scheduler `start` (:139) | `threads_mutex` -> `mutex` | joins old threads |
| scheduler `stop` (:207) | `threads_mutex`, `requestStop`, join | loop thread exit |

- `requestStop` callers (complete): `ContentAddressedMetadataStorage.cpp:1198` (`gcStop`) and `CasGcScheduler.cpp:210` (`stop`). Defined at :192.
- Remount: no remount verb exists at this commit.
- Interleaving (review item 3) confirmed: REBUILD holds `gc_round_mutex`; RUN holds `gc_scheduler_mutex`, waits `gc_round_mutex`; START holds `lifecycle_mutex`, waits `gc_scheduler_mutex`; STOP waits `lifecycle_mutex` before `requestStop`. STOP cannot reach the rebuild until the rebuild ends on its own. A second REBUILD waits on `gc_scheduler_mutex` the same way. `shutdown` signals teardown first, so it does reach the round. FORGET does not.
- Time bound: none. Only `rebuild_edge_budget` (edges and memory). Stops come from `stop_signal` (scheduler) and `backgroundStopRequested` (teardown; definition in `CasGc.h` not traced).
- Docs: `garbage-collection.md:1468` "It has no time limit; `SYSTEM CAS GC STOP` stops it." `debugging.md:500-524`: "`STOP` does not interrupt a manual `SYSTEM CAS GC RUN`; it waits until that round ends." `debugging.md:628`: "A rebuild that stops before its commit leaves the adopted baseline as it was."
  - PROSE P4 IMPRECISE: STOP stops a rebuild only when no RUN/START/FSCK sits between them; otherwise STOP waits for the rebuild to finish.
- Test `CASGCTeardownStop.StopEndsARebuildThatAManualRoundWaitsBehind` (`src/Disks/tests/gtest_cas_gc_teardown_stop.cpp:511-~570`): parks the rebuild in a RoundStart row hook; a manual RUN blocks holding `gc_scheduler_mutex`; STOP expected to set `gc_stopped_since`; asserts the rebuild's RoundFinish is `Cancelled`. Covers REBUILD + RUN + STOP. Does NOT cover START queued between them, a second REBUILD, or FSCK holding `lifecycle_mutex`.

## 4. Dashboards and alerts

All statistics columns of `system.cas_gc` are `Nullable(UInt64)`; `FoldStatsHead` (`CA/Formats/CasFoldStatsFormat.h`): "an absent key means 'unknown'". In a written head the bare-argMax fields are set unconditionally, except: `blobs_condemned_stored_bytes` unset on overflow (`CasGc.cpp:1889`); any field absent in a head from another version; `server_roots_*` set in `checkMountLeases` (`CasGc.cpp:1641`). A failed collection step writes no head (`writePoolStatistics` :6362). `argMax` skips NULL, so a NULL latest value shows an older value as current.

Bare `argMax` over Nullable (CODE), `utils/cas-monitoring/dashboards/`:

| File | Panel | Columns |
|---|---|---|
| `sql/cas-sql-gc.json` lines 2967/2968 | 25 "Pool inventory (latest GC statistics)" | `namespaces_live`, `namespaces_creating`, `namespaces_removing`, `namespaces_stuck_removing`, `namespaces_held`, `server_roots_live`, `server_roots_fenced`, `ref_log_objects`, `blobs_condemned`, `blobs_condemned_stored_bytes` (10) |
| `sql/cas-sql-overview.json` lines 3837/3838 | 30 "Garbage now: bytes, blobs, age" | `blobs_condemned_stored_bytes`, `blobs_condemned` (2) |

- Already tuple-wrapped: `blobs_referenced`, `blob_references`, both `*_payload_bytes`, `manifests_owned`, `manifests_owned_stored_bytes`, `inline_files`, `inline_payload_bytes`, `namespaces_removing_oldest_age_rounds`, `blobs_condemned_oldest_age_rounds`; panel 48 "Inline share".
- Non-statistics `argMax` over String (not Nullable, fine): `argMax(phase, duration_microseconds)` gc.json 1613/1614; `argMax(r.error, ...)` gc.json 2095/2096; `argMax(substring(error,1,200), ...)` incident 852/853.
- PR 3166 (`e0cfa50765ca`, merged 2026-12-21 17:23, before `74746eea3555` 17:28): before it all 14 inventory `argMax` were bare. It wrapped the sums in `tuple` (SQL point partly fixed, 12 bare remain) and, in `504ce93c6e3c` "Keep the disk in Prometheus pool statistics panels", fixed the PromQL point.
- PromQL now: all 27 gc and 11 overview expressions use `max by (namespace, chi, disk)` + `label_replace` disk, `and on (namespace, chi, hostname, disk)`, `== on (namespace, chi, disk) group_left () max by (namespace, chi, disk)`. Panel 45 (growth) same pattern with `last_over_time`. Before 3166: `== scalar(max(...))` with `on (namespace, chi, hostname)`.
- Observation (CODE, low): panel 38 "Garbage arrival" adds `sum by (namespace, chi)` of `CASBlobsDeletedBytes` (no disk label) to each disk's series; with two CAS disks on one cluster the deleted bytes of both disks land on each.
- Alerts (CODE): `utils/cas-monitoring/alerts/cas-alerts-prometheus.yml` lines 229, 301, 311, 322, 334, 344, 356, 367: `scalar(max(ClickHouseAsyncMetrics_CASPoolStatisticsGeneration_cas))` with `on (instance)`: global max across every scraped pool with a disk named `cas`; a second cluster with a higher generation silences the first. `cas-alerts-operator.yml` 217-355 uses `max by (namespace, chi)` per cluster (fine). Tests: `alerts/tests/*.test.yml`; per the PR 3144 retro, `06037_cas_runbook_queries_analyse` and the promtool tests check only parsing and names.

## 5. Queued rebuild lifecycle and `is_leader`

- Coalescing: `CasGcScheduler.cpp:295` `rebuild_request = rebuild_request.value_or(false) || force;`.
- Per request: each REBUILD query returns its own `Queued` row with the caller's `is_forced` (`CasGcScheduler.h:29-38`); `InterpreterSystemQuery.cpp:2562-2563` logs "CAS GC rebuild on disk '{}' queued". The round's `ReplayOwners` metric `is_forced` shows the coalesced value. No `system.cas_gc` field shows a queued request (`GcLiveState` has none).
- Exchange: `loop` takes the request only if Running (:839-842).

| Event | What happens to the queued request | Logged |
|---|---|---|
| `SYSTEM CAS GC STOP` | `requestStop` (:192) `rebuild_request.reset()` under `mutex` | nothing |
| `start` failure | catch resets `rebuild_request`, clears `i_am_leader` (:187) | start error only |
| teardown (`teardownBegun`) | loop returns; request lost | nothing about the request |
| terminal pool (`exit_if_pool_terminal`) | leader flag cleared (:735); request lost | nothing about the request |
| rebuild round throws, teardown + transient | - | LOG_INFO "stopped by the disk's teardown" |
| rebuild round throws, `round_stopped_by_scheduler` + transient | - | LOG_INFO "stopped by the scheduler's stop" |
| rebuild round throws, otherwise (`rebuild_force`) | dropped; leader flag cleared if non-transient (:913) | `tryLogCurrentException(log, "CA GC rebuild round failed; the request is dropped")` (:914) |
| rebuild refusal that RETURNS | `Failed` RoundFinish row via `runRoundLogged` (:343-588), `log_finish` "GC round finished..." | no "dropped" line |
| restart | in memory only | nothing |

- Header `CasGcScheduler.h:91-96`: "The request is held in memory only and coalesces with one already queued; `stop` drops it."
- PROSE P2 IMPRECISE (`debugging.md:541-547`): "the server log then says `the request is dropped`" holds only for a thrown, non-stop, non-teardown failure; STOP, restart, teardown and a returned refusal log no such line.
- `is_leader` (`i_am_leader`, in-process hint, separate from the durable lease): set/cleared at `CasGcScheduler.cpp` 187, 221, 305 (`onLeaseAcquired`), 715 (`runOneRoundNow`), 735, 857 (`report.acquired_lease`), 913, 934; read at 978 (heartbeat), 1003, 1017, 1031, 1041. Column text `StorageSystemCasGc.cpp:72`: "...cleared on stop, by a round that ends without the lease, and by a scheduled round that fails for a non-transient reason...". Metric `ServerAsynchronousMetrics.cpp:410` `CASGCIsLeader_<disk>`.
- Texts that tell the operator to act where `is_leader = 1`: code `CasPool.cpp:989`, `CasServerRoot.cpp:684,691`, `CasGcScheduler.cpp:286` ("read is_leader in system.cas_gc on each server and run the command where it is 1"); comment `InterpreterSystemQuery.cpp:1150`; docs `debugging.md:80,92,485,538,638`; `health.md:89,95,226`; `migration.md:532,647,653,669,675`; `monitoring.md:676`; `troubleshooting.md:31`; `garbage-collection.md:1466`; `mounts-and-leases.md:115`; `quick-start.md:133,139`.
- PROSE P5 IMPRECISE: after STOP on the lease holder, or after its non-transient failure, `is_leader` is 0 on every server while the durable `gc/state` lease stays with that server (`CasGcScheduler::stop` comment: "The durable `gc/state` lease stays authoritative and untouched here") until another server's loop steals it; the instruction then names no server. Same for a hung holder.

## Minor items

- M1 CODE (minor): `planOwnerReads` (`CasGc.cpp` ~6843-6894) takes `std::map<ManifestId,int64_t> owners_at_cursor` by value and mutates it (`take_at_cursor`, `.at(id)` ~6891). Call ~7470 inside a loop of at most two iterations passes it by copy; the map is not read after the call, and on the second iteration `rebuild_at_chain_end` has already cleared it (~7425). `std::move` is safe.
- M2 TEST: `tests/integration/test_cas_cross_table_copy_gc/test.py`: `PART_LOG_MARGIN_MS = 20` (:607), `OVERLAP_SEARCH_SEC = 18`, `ROUND_WAIT_SEC = 8`; `rebuild_replay_interval` (:652) = leader's `cas_gc_log` `ReplayOwners` `PhaseFinish` minus its duration; `parts_published_inside` (:673). `test_gc_rebuild_round_on_two_servers` (:690-767) asserts only that some follower `NewPart` falls inside that window +/- 20 ms. No synchronization point; the phase spans all tables, not the replay of the `rb_kept` life. Clock skew between containers is inside the margin's budget only by luck.

## Backlog tasks (`docs/superpowers/cas/backlog/tasks/`, working-tree versions)

Format: what it asks / review item it overlaps / what the review does not mention.

- CAS-636 (In Progress): show and control a queued rebuild / items 3, 5 (D1, D3, D5, D17) / notes "STOP, START and a second REBUILD wait behind a manual RUN"; its "only the server log says so" is IMPRECISE for STOP (nothing is logged).
- CAS-637 (In Progress): classify read outcomes once for rebuild and fsck / items 1a, 1b / also D8 (cursor below adopted after a lost log), D9, fsck late recheck, lagging manifest GET.
- CAS-635: fold the rebuild into the regular round code (D2, D16) / structural home for 1b's "Hold means wait" / review does not ask for it.
- CAS-638: rebuild memory (D6) / none of the five items / memory bound, no time bound.
- CAS-648: precommit with a missing body: rebuild refuses where the fold skips; fsck does not report it / adjacent to 1a (same refusal family) / fsck gap.
- CAS-649: unknown hash algorithm word -> CORRUPTED_DATA from `blobHashAlgoFromWord` (`CasEnumWireTable.h:69`) -> 7499 catch -> chain end / sibling of 1a/1b (finding 1c) / not in the review.
- CAS-547: seal read failure reported as UNDECODABLE / 1a / at `74746eea3555` `read_prior_seal` already reads outside the try: stale or fixed.
- CAS-141: repair of undecodable `gc/state` / 1a (7040 site) / largely implemented (`without_lease`, `lost_state_token`, `state_decode_error`).
- CAS-142: record refused rebuilds and attempt reuse / item 5 (refusal returns a `Failed` row, no "dropped") / attempt reuse.
- CAS-144: rebuild safety against live writers; merge into CAS-506 suggested / none directly / writer race.
- CAS-506: make the rebuild usable on a stopped pool; owner decision 2026-11-19 to remove `SYSTEM CAS GC REBUILD` from SQL and keep only `clickhouse-disks cas-gc-rebuild` in exclusive mode / items 3 and 5 vanish if SQL REBUILD goes / the review does not mention that SQL REBUILD is slated for removal; check whether that decision still stands, since the code at `74746eea3555` runs REBUILD as a scheduler round with the lease.
- CAS-44: rebuild finds the newest seal by LIST; a total listing blackout on a pruned pool reads "virgin" and carries no holds / none / LIST authorizing destruction on the absent-`gc/state` path.
- CAS-372: deposed GC leader: false CORRUPTED_DATA (S8) naming `SYSTEM CAS GC REBUILD`, `gc/gen` leak below the prune cursor (S9), late round commit (S2), janitor cursor (S17) / item 1a in spirit (CORRUPTED_DATA that is not bad bytes) / S9 leak and the unactionable REBUILD instruction.
- CAS-496: superseded leader logs CORRUPTED_DATA at Error for a run its successor deleted; classification shipped in PR 2941, scheduler severity open / 1a family (absent object -> CORRUPTED_DATA) / log severity.
- CAS-324: soak end checkpoint races outdated-part cleanup and GC; S46 reads the leader once / item 5 (`is_leader` read once) / harness, not product.
- Extra title hits:
  - CAS-119: multipart lifecycle rule guidance / none.
  - CAS-133: record the GC leader's host in `gc/state`; follower `GC RUN` row names it / item 5 (`is_leader` discovery); owner rejected the `clusterAllReplicas(... is_leader=1)` recipe as the contract, yet that recipe is what P5's texts give.
  - CAS-145: soak card that loses `gc/state`, rebuilds, converges, measures residue / items 1a, 2 / no soak coverage of rebuild at all.
  - CAS-149: disk lifecycle (UNMOUNT/eject) / item 3 (stop paths) / disk never torn down on DROP TABLE.
  - CAS-222: ASan memory tracking fix on release lines / none.
  - CAS-234: split `CasRefLedger.cpp` / none.
  - CAS-289, 289.3, 289.4, 289.5: dashboards and alerts; v2 blocked panels; lifecycle CurrentMetrics; fault-injected red tiles / item 4 / no semantic fixture for statistics panels (only 289.5's red-tile drive).
  - CAS-296.1: `SYSTEM CAS MOUNT/UNMOUNT` / item 3 / -.
  - CAS-302: sync old 26.6 fixes into `cas-gc-rebuild` / none.
  - CAS-33.3: registry so manifest-less blobs retained after a rebuild become reclaimable / item 2 (the "nobody" rows) / requires a new object kind.
  - CAS-334: legacy marker races / none.
  - CAS-376: rebuild vs an old in-flight catalog erase / none (safety question).
  - CAS-498: `cas-gc-rebuild` on local object storage needs read-only disk but must write / item 5 adjacent (refusal "another GC leader holds the lease") / CLI path.
  - CAS-553: part-folder single-flight followers / none ("rebuild" is a part-view rebuild).
  - CAS-5: event for republish over a condemned blob / none.

## Could not establish

- Whether a zero-marker blob (no row, no intent, manifest gone) contributes to `CASPoolBlobsCondemnedOldestAgeRounds`; and whether any later path reaches it. Traced to `resolveFresh` emitting `WithoutRow{zeroMarker}` and to markers being dropped on carry-forward; not traced further.
- The orphan-manifest sweep's eligibility rule (writer epoch / build floor). Taken from the docs, not traced in code.
- `backgroundStopRequested`'s definition in `CA/Gc/CasGc.h`, i.e. whether teardown alone reaches a rebuild that a RUN is queued behind (likely, since `shutdown` signals before locking).
- Whether `ObjectStorageBackend::emuMintToken`'s "no etag" path is reachable on the S3 backends shipped (it is on the emulated path); whether `CasRequests::mint` can fire on a real S3 answer in practice. Both are code-reachable; frequency unknown.
- Whether the owner decision in CAS-506 (remove SQL REBUILD) still stands; the code at `74746eea3555` keeps the SQL command as a scheduler round.
- Exact current line numbers of `ownerChangesAbove`, `planOwnerReads` and the commit `op.replace(layout.gcStateKey(), ...)` are approximate (marked `~`); symbols are exact.
