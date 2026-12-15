# CAS pool statistics: running sums in the fold seal {#cas-pool-statistics-sums-in-seal}

Code base: `cas-pr1` at `497e57f2a796`. `CAS/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.
Supersedes `docs/superpowers/specs/2026-12-05-cas-pool-statistics-full-design.md`.

## Decision {#decision}

Six pool figures are running sums stored in the fold seal next to the cursors. New seal sums = parent seal sums + this fold's deltas.
The fold already reads the parent seal (`discover_ref_seal`, `CAS/Gc/CasGc.cpp:2809`), and the seal is adopted by the same `gc/state` CAS as the cursors.
So a sum moves exactly when the edges it describes move. It needs no extra request, no re-count, and no leader memory.

| Key | Meaning | Delta source |
|---|---|---|
| `blob_references_payload_bytes` | `blob_size` summed over surviving edges | reducer, per blob: `(cur_edges - prior_edges) * size` |
| `blobs_referenced_payload_bytes` | `blob_size` of blobs with in-degree > 0 | reducer, per blob: `+size` on 0 to >0, `-size` on >0 to 0 |
| `manifests_owned` | manifests whose activation the fold applied and whose release it has not | intake: `+1` / `-1` per manifest edge |
| `manifests_owned_stored_bytes` | stored bytes of those manifest objects | intake: `got->bytes.size()` |
| `inline_files` | `Inline` entries of those manifests | intake: count of `Inline` entries |
| `inline_payload_bytes` | `ManifestEntry::size` of those entries | intake |

Failure asymmetry: a wrong figure costs a gauge; a throw into the fold stops reclaim for the whole pool.
So every doubt makes a figure unknown, and no statistics code may throw into the fold.

## Wire format {#wire-format}

- `CasFoldSeal` gets `PoolPayloadSums`: six `std::optional<uint64_t>` (`CAS/Formats/CasFoldSealFormat.h:189`).
- Encoder: each known figure is one `writeU64StringField` on the meta line (`CasFoldSealFormat.cpp:256-263`); an unknown one is absent. Absent means unknown, never 0.
- Decoder: the meta loop (`CasFoldSealFormat.cpp:385-390`) reads each of the six keys with a helper that consumes any JSON value.
  A non-string value (`null`, a number) or bad digits give unknown, and the seal still decodes. `readString` alone would throw on a non-string (`CasTextFormat.cpp:230`). Broken JSON stays corruption, as for any key.
- Older readers skip the keys (`skipUnknown`, line 389); older leaders write seals without them, which gives unknown.
- Reservation: `foldSealFixedBytes` (`CAS/Formats/CasRefCatalogFormat.cpp:305`) measures a seal with all six sums at `UINT64_MAX`, so catalog admission (line 381) reserves them.
- A catalog admitted under the old reservation can sit within those ~300 bytes of the object cap. When the seal with sums fails `checkFoldSealObjectBytes` (`CasFoldSealFormat.cpp:214`), the producer encodes it once more without sums.
  The figures become unknown and the round goes on. The choice depends only on the seal's content, so a replay gives the same bytes.

## Where each delta is computed {#delta-sites}

**Blob sums, in the reducer** (`CAS/Gc/CasBlobInDegree.cpp`, `foldDeltasIntoGeneration`):
- `BlobDelta` gets `uint64_t size`, filled from `entry.blob_size` at its only producer, `foldManifestEdges` (`CasGc.cpp:1806`).
  It grows from 64 to 72 bytes (`CasBlobInDegree.h:307`). The size has to travel with the delta through bucketing, sorting and rebuild flushes.
  A side map keyed by blob would hold every blob of the pool during a rebuild and break its memory bound per flush (`CasGc.cpp:6269`).
  Measure the `ReduceBlobReferences` phase on the yardstick before and after.
- `BlobSourceRetirement` gets `size` too, from the body the sweep already decoded (`CasOrphanManifestSweep.cpp:1019-1023`).
- Per blob, the merge keeps `prior_edges` (incremented where a prior edge row is consumed, line 965) and `cur_size` (from each consumed delta or retirement, lines 966-1002).
- `closeBlob` (line 870) applies both formulas when `cur_edges != prior_edges`. A missing `cur_size`, two different sizes, or overflow sets `doubt`.
  The blob key is a content hash, so one blob has one size in every manifest by construction. The check costs one comparison.
- Set semantics carry over: a duplicate `+1` or an unmatched `-1` changes no edge count, so it changes no bytes.
- Output: `RetiredMergeResult` gets `{references_added, references_removed, distinct_added, distinct_removed, doubt}` and `retirements_matched` (a retirement that found the edge present).

**Manifest sums, at the ref intake** (`CasGc.cpp`):
- `foldManifestEdges` (line 1748) returns `sign * {1, got->bytes.size(), inline count, inline bytes}` for the manifest it read.
- The edge shapes come from `manifestEdgesOfTxn` (`CAS/Pool/CasRefProtocol.cpp:778`):

| Transition | Edge | Sums |
|---|---|---|
| `AddPrecommit`, body read | `+1` | add |
| `AddPrecommit`, body absent, build dead (`CasGc.cpp:3696-3711`) | skipped | none |
| `Promote`, `Move` | none | none |
| `RemovePrecommit` / `RemoveCommitted`, body read | `-1` | subtract |
| `RemovePrecommit`, body absent (line 3686) | skipped | none: the add stays counted, as its edges stay |
| terminal `remove_namespace` | one `-1` per owner, through the same path (lines 3779-3782) | subtract per owner |

- Staging: manifest deltas join `log_deltas` in the per-log buffer (lines 3675-3677). A mid-log clamp discards them with the log (line 3761).
  They merge only at the cursor-advance site (lines 3763-3786), next to `++logs_applied`. So each log contributes exactly once, also on the second walk pass.
- The abort path that clears `deltas` (lines 4046-4051) clears the manifest deltas too.

**Composition** (in `fold`, before `encodeFoldSeal` at line 4876):
- Per figure: `new = parent + added - removed` over reduced shards; a pure-carry shard adds 0. Underflow or overflow gives unknown.
- `blobs_referenced_payload_bytes > blob_references_payload_bytes` makes both unknown. Each distinct blob has at least one reference, so this check catches drift.

## Crossings in shards that are not reduced {#unreduced-shards}

The reducer sees every 0-to-1 and 1-to-0 crossing of every shard it reduces: it streams the whole prior run of that shard.
A shard is pure-carried only with an empty delta bucket and no retirements (`CasGc.cpp:4682-4683`). With `gc_shards == 1` the test is `folded_any`, which every merged log sets (lines 3787, 3907).
So a carried shard has no crossing this round, and its contribution of 0 is exact. Deltas are never held back for a later round, so nothing can drift.

## Starting values and unknown {#unknown}

| Situation | Result |
|---|---|
| `state.snap_generation == 0` (new pool, as at line 4281) | all six start at 0, exact |
| parent seal lacks a key (older pool, or a seal written by an older leader) | that figure unknown |
| any `doubt` in a reduced shard | both blob figures unknown |
| `retirements_matched > 0` | the four manifest figures unknown (see below) |
| overflow, underflow, failed invariant | that figure (or pair) unknown |
| a statistics step throws | the figures it feeds unknown |
| `SYSTEM CAS GC REBUILD` | absolute values |

- Unknown stays unknown: an absent parent key gives an absent new key. Only a rebuild writes a known value again.
- A matched retirement removes edges of a manifest that has no owner (the sweep never takes an owned one, `CasOrphanManifestSweep.cpp:650`). Its activation was counted and no release ever will be, so the manifest figures can no longer be exact.
- Determinism: the seal is a deterministic artifact. Each round writes under a fresh attempt (`lease.seq`, `CasGc.cpp:2770-2775`), so a figure made unknown by a caught failure cannot collide with another body under the same key.

## No throw into the fold {#no-throw}

- Reducer statistics are integer arithmetic with `__builtin_*_overflow` and no allocation.
- The intake step, the shard addition and the composition each run inside `tryStatisticsStep` (`CasGc.cpp:5412`) under a new `StatisticsStepForTest::SealSums`.
  A failure makes the figures unknown and the fold goes on. As for every statistics step today, a stop request or pool teardown still propagates.

## Rebuild {#rebuild}

- The rebuild calls `foldManifestEdges(+1)` for every committed and precommit owner (`CasGc.cpp:6392-6426`) and refuses on a missing body. The intake sums start at 0, so they are absolute.
- Each flush folds onto the shard's earlier flushes (`flush_shard`, line 6269), and the first flush starts from an empty run. Summing the byte deltas of every flush (not resetting them, as line 6275 resets `shard_counts`) gives absolute values.
- The rebuild ignores the parent sums and writes known values into its seal (line 6499).

## Exposure {#exposure}

Reuse the path of the existing figures:
- Add the six keys to `FoldStatsHead` and `kHeadCounts` (`CAS/Formats/CasFoldStatsFormat.cpp:49-64`), and their descriptions to `CAS/CasDiskMetrics.cpp:20-33`.
  That gives `Nullable(UInt64)` columns in `system.cas_gc` (`StorageSystemCasGc.cpp:35-40`) and `CASBlobReferencesPayloadBytes` etc. per disk.
- Fill them from the seal just written, in the collection steps (`CasGc.cpp:1109-1147`, rebuild 6511-6543).
  The leader publishes them through `adoptStatistics` (line 5533). Followers read `fold_stats.zst` (line 5555) unchanged.
- The seal is the durable source. `fold_stats.zst` only displays it. A lost statistics object hides the figures for one fold and loses nothing.
- Update `docs/en/operations/system-tables/cas_gc.md`, `docs/en/antalya/cas/operations/monitoring.md` and `05821_cas_gc_table.reference`. Render the sums in `cas-inspect` (`renderFoldSeal`).

## Tests {#tests}

All of them match the `CAS*` filter. "Oracle" means a count from scratch over the owners' manifest bodies.
- `CASFoldSealCodec`: `PayloadSumsRoundTrip`, `SealWithoutSumsDecodesUnknown` (golden bytes of a current seal), `MalformedSumValueIsUnknown`, `NonStringSumValueIsUnknown`, `FixedReservationCoversSums`; `CASGCPoolStatistics.SealOverCapWithSumsIsWrittenWithout`.
- `CASBlobInDegree`, one per transition: `FirstEdgeAddsDistinctAndReferenceBytes`, `SecondEdgeAddsReferenceBytesOnly`, `ReleaseOfOneOfTwoSubtractsReferenceBytesOnly`, `ReleaseOfLastSubtractsDistinctBytes`, `DuplicateAddAndUnmatchedRemoveChangeNoBytes`, `MatchedRetirementSubtractsBytesAndCounts`, `SizeConflictSetsDoubt`.
- `CASGCPoolStatistics`, one per intake transition: `PrecommitAddCountsManifestAndInline`, `PromoteAndMoveChangeNothing`, `PrecommitRemovalReleases`, `RemovedPrecommitWithoutBodyChangesNothing`, `DeadBuildSkipChangesNothing`, `CommittedRemovalReleases`, `RemoveNamespaceReleasesEveryOwner`, `ClampedLogContributesNothing`, `AbortedRefFoldingContributesNothing`.
- `CASGCPoolStatistics`, whole rounds: `FreshPoolStartsAtZero`, `PureCarriedShardsStayExact` (`gc_shards = 4`, deltas in one shard, oracle), `SealWithoutSumsGivesNullUntilRebuild`, `NewLeaderContinuesFromSeal`, `ForcedThrowInSealSumsKeepsFoldGoing` (hook throws: the round commits, seal runs and cursors equal a run without the hook, figures `NULL`), `MatchedRetirementMakesManifestFiguresNull`.
- `CASGCRebuild`: `RebuildWritesAbsoluteSums` (oracle, small `rebuild_edge_budget` so shards flush several times), `RebuildRestoresKnownSums`.

## Limits {#limits}

- The manifest figures trust the ref protocol's rule of one owner per manifest. Edges are a set, but these figures are counters, and the fold does not check the rule again.
- They describe the fold's view, the same one the edges describe. A counted unfinished build whose body was lost stays counted until a rebuild, as its edges do.
- Payload bytes exclude the blob envelope; stored blob bytes would add `blob_header_len` per distinct blob.
- In a pool with mixed versions, one round by an older leader makes the figures `NULL` until `SYSTEM CAS GC REBUILD`.

## Amendment 2026-12-15: gaps found by the audit {#amendment-2026-12-15}

Target tree: branch `work/antalya-26.8/intro-pr6-gc-rebuild-round-statistics` (rebuild as a leader round plus the statistics object with the two reducer counts). Line numbers above are stale; every site is named by symbol.
Each item is a proposal until the owner confirms it.

| № | Gap | Decision |
|---|---|---|
| 1 | `blobs_referenced` and `blob_references` live only in the statistics object and in leader memory. They vanish at a restart or a leader change and return per shard as shards are reduced. | The seal carries eight figures: the six sums plus these two counts as pool totals. Same rule: new = parent + delta over reduced shards, a carried shard adds 0. Stored blob bytes can then be derived after a takeover. |
| 2 | Nothing says why a figure is unknown. | `WritePoolStatistics` phase row gets `is_blob_sums_known` and `is_manifest_sums_known`. The fold logs one warning at each change from known to unknown and names the cause: `parent_seal_without_sums`, `size_doubt`, `matched_retirement`, `seal_over_cap`, `step_failed`, `arithmetic`. |
| 3 | How often a matched retirement happens is not measured, and one makes the four manifest figures unknown until a rebuild. | The reducer result `retirements_matched` goes into the `ReduceBlobReferences` phase row. The figures ship as specified; the soak run reads the key before the docs promise anything about how long manifest figures stay known. |
| 4 | A rebuild holds both the parent's sums and its own absolute ones and compares nothing. | The rebuild logs the difference per figure when the parent's figure is known, at information level, with the note that the two differ on a busy pool because the replay cut differs. No phase key. |
| 5 | Dead-build skip followed by a late body: the add is skipped (body absent, build dead), the body lands later, the removal folds with the body present and subtracts a manifest that was never added. | Documented limit, no code: the four manifest figures can read low by one per such build until a rebuild. Underflow still gives unknown. The transition table gets this row. |
| 6 | "Refresh by rebuild" does not say what a rebuild costs. | Docs state the command, that it runs as a queued GC round, what it does to the deletion pipeline and that every pool needs one after the upgrade of all servers that can lead GC. |
| 7 | No test compares incremental sums with a rebuild or with an independent count on real parts. | Two tests are added to the list: gtest `CASGCRebuild.RebuildEqualsIncrementalAfterChurn` (many rounds with adds, releases, namespace removals and sharded reduces, then a rebuild on a quiet pool: all eight figures equal); stateless test: after inserts, a merge, a mutation and `DROP TABLE` on a quiet pool, `blob_references_payload_bytes` of `system.cas_gc` equals the same field of `SYSTEM CAS FSCK`. |

Format: older readers skip unknown keys of the seal meta line, so no setting for the old write format is needed.
