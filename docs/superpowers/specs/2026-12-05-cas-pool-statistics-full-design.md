# CAS pool statistics, full version: design draft {#cas-pool-statistics-full}

Draft for the owner. Code read at `6ecbefac7c3d` (`work/antalya-26.8/cas-observability`). Nothing was built or run.
`CAS/` is `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. Short names: `Gc.cpp` = `CAS/Gc/CasGc.cpp`,
`InDegree.cpp` / `.h` = `CAS/Gc/CasBlobInDegree.cpp` / `.h`, `StatsFmt` = `CAS/Formats/CasFoldStatsFormat`,
`Fsck.cpp` = `CAS/Tools/CasFsck.cpp`. The small version is `docs/superpowers/specs/2026-12-04-cas-pool-statistics-design.md`.

## 1. Decision {#decision}

1. **Every new figure is a sum kept in the statistics object and updated at each fold from manifest bodies the fold
   already reads.** No run, seal or `gc/state` change. No stored size per blob or per edge. 0 extra requests in a
   regular round.
2. **Two accumulators.** Blob bytes (distinct and per reference) in the reducer, per GC shard line. Manifest count,
   manifest bytes and inline bytes at the ref intake, pool-wide on the head.
3. **The leader reads the parent statistics object once per leadership change, before the fold starts.** A sum that
   cannot be recomputed from a run dies at every restart otherwise. This reverses a rule of the small version; see
   [question 2](#questions).
4. **Baseline.** A new pool starts from zero. `SYSTEM CAS GC REBUILD` writes absolute values for every figure: its
   round reads every owned manifest already. A non-destructive baseline pass is designed in [options](#options) and
   **not** built in this step; see [question 1](#questions).
5. **Counts of the small version converge without a rebuild:** a folding round re-counts, read-only, shards whose line
   has no counts, under a time budget. It writes nothing but the statistics object.
6. Failure asymmetry, unchanged: a wrong or missing number costs a gauge; a throw in the fold stops reclaiming. Every
   new step is inside `tryStatisticsStep` (`Gc.cpp:5388-5406`); a doubt makes the figure unknown, never 0.

## 2. What a user gets {#figures}

Metric name = `CAS` + head key in PascalCase + `_<disk>` (`CAS/CasDiskMetrics.cpp:40-43`, `:93-116`); the same key is a
`Nullable(UInt64)` column of `system.cas_gc` (`src/Storages/System/StorageSystemCasGc.cpp:101-106`). "First tick" = the
first GC tick reads the adopted object (`Gc.cpp:5532-5573`): at most `cas_gc_interval_sec` (60 s,
`CAS/ContentAddressedSettings.cpp:63`) plus two reads.

| Head key | Meaning | Unit | Exact? | Known after a restart | Source | Status |
|---|---|---|---|---|---|---|
| `namespaces_live`, `_creating`, `_removing`, `_stuck_removing`, `_held` | catalog rows by state; stuck and held lives | namespaces | exact at the fold's catalog cut | first tick | fold (`Gc.cpp:1110-1121`) | small version |
| `server_roots_live`, `server_roots_fenced` | mounts GC counts live; fenced | server roots | GC's classification | first tick | `checkMountLeases` (`Gc.cpp:983`) | small version |
| `ref_log_objects` | ref log objects listed, not yet deleted | objects | listing hint | first tick | `PlanFold` (`Gc.cpp:1016-1019`) | small version |
| `blobs_condemned`, `blobs_condemned_bytes`, oldest candidate age | deletion pipeline | blobs, stored bytes, rounds | exact | first tick | seal summaries (`Gc.cpp:1122-1142`) | small version |
| `blobs_referenced`, `blob_references` | distinct referenced blobs; references | blobs, references | exact for the adopted runs | first tick. Today lost at the first fold of a new leader (`Gc.cpp:5464-5471`); with this design kept | reducer (`InDegree.cpp:874-878`) | small version, convergence fixed |
| `blobs_referenced_payload_bytes` | payload bytes of distinct referenced blobs: data after deduplication | bytes, blob header excluded | exact on an unbroken chain from a baseline; nominal (sizes as manifests declare them) | first tick when the adopted object has it; unknown after a chain break until a baseline | reducer, new | **new** |
| `blob_references_payload_bytes` | blob payload bytes summed per reference: blob data as parts see it | bytes | same | same | reducer, new | **new** |
| `manifests_owned` | manifests owned by a committed ref or an unfinished part | manifests | approximate: trusted history ([error model](#errors)) | same | ref intake, new | **new** |
| `manifests_owned_stored_bytes` | stored (compressed) size of those manifest objects | stored bytes | approximate | same | ref intake, new | **new** |
| `inline_files`, `inline_payload_bytes` | files stored inside those manifests, and their bytes | files, bytes | approximate | same | ref intake, new | **new** |
| `previous_fold_duration_microseconds` | duration of the leader's previous folding round | microseconds | exact, one fold late | first tick | leader, new ([question 5](#questions)) | **new** |

Derived by the reader, not stored: deduplication by bytes = `blob_references_payload_bytes / blobs_referenced_payload_bytes`;
data as parts see it = `blob_references_payload_bytes + inline_payload_bytes`; stored blob bytes =
`blobs_referenced_payload_bytes + blobs_referenced * blob_header_len`; inline share = `inline_payload_bytes` over the
data as parts see it. `CASGCLastRoundDurationSeconds` (leader only) and the `CASFsck*` metrics stay as they are.

Why inline matters: a file up to 1 MiB is stored inside the manifest (`kMaxManifestInlineEntryBytes`,
`CAS/Pool/CasPartWriteTxn.h:19`; decided in `WriteBufferInlineOrBlob`, `CAS/ContentAddressedTransaction.cpp:1227-1228`).
A small part is inline as a whole and has no blob.

## 3. How each new figure is maintained {#maintenance}

### 3.1 Where the sizes come from {#sizes}

| Fact | Where |
|---|---|
| The fold decodes the manifest body for a `+1` and for a `-1` edge; a blob entry carries `blob_size`, payload bytes | `Gc.cpp:1766-1770`, `:1803-1812`; `CAS/Formats/CasPartManifestFormat.h:58-73` |
| An inline entry carries its bytes; `ManifestEntry::size` returns their count; the stored body size is `got->bytes.size` | `CasPartManifestFormat.h:72`; `CAS/Formats/CasPartManifestFormat.cpp:162-173`; `Gc.cpp:1821` |
| Same blob ref, same payload size: a writer that finds the body present refuses another size as `CORRUPTED_DATA` | `CAS/Pool/CasPartWriteTxn.cpp:442-449` |
| An absent body emits no delta. A committed `-1` without a body holds the life; a removed precommit without a body is skipped | `Gc.cpp:1767-1768`, `:3664-3665`, `:3691-3735` |
| The only other source of an edge removal is the orphan sweep, which has the decoded body in hand | `CAS/Gc/CasOrphanManifestSweep.cpp:985-1022` |
| A run row is `ref`, `src`, `mark`: no size | `CAS/Formats/CasRecordStreamFormat.cpp:198-200` |

Consequence: every edge that appears or disappears in the reducer has a size in the delta or retirement that moves
it. A `1 -> 0` transition never needs a `GET` of a deleted manifest: the removal that causes it was built from the body.

### 3.2 Blob bytes, in the reducer {#blob-bytes}

- `BlobDelta` and `BlobSourceRetirement` get `payload_bytes` (`InDegree.h:285-301`, `:314-318`), set from
  `entry.blob_size` at `Gc.cpp:1807-1811` and `CasOrphanManifestSweep.cpp:1020-1022`. Memory only.
- Per edge key (`InDegree.cpp:964-1009`): `was` = the edge is in the prior run; `present` = after deltas and
  retirements. `!was && present` adds the size to "references added"; `was && !present` adds it to "references removed".
- Per blob in `closeBlob` (`InDegree.cpp:870-878`), with a new count of prior edges: 0 prior and `cur_edges > 0` adds the
  size to "distinct added"; prior > 0 and `cur_edges == 0` adds it to "distinct removed".
- `RetiredMergeResult` returns the four sums next to `blobs_referenced` (`InDegree.h:402-403`). Two sizes for one blob
  in one fold, or a transition without a size: the reducer sets a flag and goes on. The flag makes the shard's two byte
  sums unknown. **No size check throws.**
- `continueFrom` (`CAS/Gc/CasGcStatistics.cpp:36-91`), per shard: reduced with a known parent line = parent + added -
  removed, unknown on underflow; reduced or empty with no parent run (`Gc.cpp:4666-4667`) = from zero; carried = copied.
- Rebuild: a shard is flushed several times with the previous flush as prior (`Gc.cpp:6253-6269`), so the sums add up
  over its flushes. Today `shard_counts[shard]` is reset per flush (`Gc.cpp:6259`); the byte sums need their own total.

Cost: 0 requests. `BlobDelta` grows from 64 B (`InDegree.h:307-309`, a pinned hot-row size) to 72 or 80 B, not compiled.
About 40 lines in the reducer, 10 in the delta producers.

### 3.3 Manifest and inline sums, at the ref intake {#manifest-sums}

- `foldManifestEdges` returns, per body read, a signed change of four values: 1 manifest, `got->bytes.size`, inline
  files, inline bytes (`Gc.cpp:1749-1828`).
- Staged per ref log record next to `log_deltas` (`Gc.cpp:3653-3655`), merged where the whole record folds
  (`Gc.cpp:3741-3748`), dropped with a held record (`:3738-3739`) and with an aborted ref fold (`:4023-4028`).
- Head value = parent value + round change. Known only when the parent value is known or the round is a baseline.
- Rebuild: the sum over every owned manifest it reads (`Gc.cpp:6362-6395`) is the absolute value.

Cost: 0 requests, about 60 lines. No per-namespace line: the small version cut those for their size (12 to 27 MB per
fold at 100,000 tables), and one unknown life hid the pool total anyway.

### 3.4 The chain: parent object at a leadership change {#chain}

- Today the leader continues only from memory (`held_statistics`, `CAS/Gc/CasGc.h:1482`; `Gc.cpp:5464-5471`). A new
  leader starts over; `docs/en/antalya/cas/operations/monitoring.md:232-235` says so.
- New: in `LoadParentRuns`, after the parent seal is read with its checksum (`Gc.cpp:1078-1090`), a leader that holds
  no snapshot bound to the parent reads `foldStatsKey(parent)`: **1 `GET`, `Retry::standard`, before the fold writes
  anything.** Identity check as today (`isBoundTo`). A 404, a decode error or an unbound body: start over, as today.
- This is not the placement the review rejected. That one read the parent between the seal write and the commit, so
  deletes and the commit waited behind two request windows. Here the seal read two lines above has the same policy
  (`Gc.cpp:5272`), so a store outage ends the round at the seal read, before the statistics read.
- Object growth: about 120 B per shard line and 400 B on the head, hand-counted. Readers skip unknown keys on the head
  and on shard lines (`StatsFmt.cpp:119`, `:148`); an absent key is "unknown" (`StatsFmt.h:22`). No new format id.

### 3.5 Requests added {#requests}

| Situation | Added |
|---|---|
| folding round, leader holds the bound snapshot | 0 (the statistics `PUT` exists, `Gc.cpp:5491-5506`) |
| first folding round after a start or takeover | 1 `GET` of the parent object |
| shard re-counted ([4.2](#recount)) | 1 streamed `GET` per run object of the shard (`InDegree.cpp:233-256`); 0 `PUT` |
| shard reduced by the fold | 0 |
| rebuild round | 0 |
| follower | unchanged: 2 `GET` per change of the adopted pair (`Gc.cpp:5545`, `:5561`) |

## 4. Baseline and convergence {#baseline}

### 4.1 Baseline events {#baseline-events}

| Event | What becomes known | Bound |
|---|---|---|
| first fold of a new pool (parent `snap_generation` is 0) | everything, from zero | 1 folding round |
| a shard with no parent run | its blob sums, from zero | that fold |
| `SYSTEM CAS GC REBUILD` round | everything, absolute (`Gc.cpp:6478-6485`, `:6511-6512` already do it for the counts) | 1 round, at most `cas_gc_rebuild_time_budget_sec` = 3600 s (`ContentAddressedSettings.cpp:81`); a round over budget adopts nothing |
| re-count ([4.2](#recount)) | `blobs_referenced`, `blob_references` only | below |

An existing pool, after the upgrade: the counts converge by themselves. The six new sums are unknown until a rebuild.
Establish the baseline after every server that can lead GC runs this version: a fold led by an older build writes
shard lines and a head without the new keys, and the next leader reads them as unknown.

What the rebuild costs on a healthy pool, which is why it should not be the only way for long: it needs `FORCE`
(`Gc.cpp:6188-6195`); it condemns nothing and resets the sweep cursors (`Gc.cpp:6423-6431`, `:6460-6461`, `:6522-6525`), so
blobs awaiting deletion are found again by the intent sweep, 999 keys per round (`ContentAddressedSettings.cpp:70`); the
lease holder folds and deletes nothing else for the duration; and it must fit its time budget in one go.

### 4.2 Re-count of a shard without counts {#recount}

Evaluation of "reduce or re-count a shard that has no statistics":

| | Forced reduce | Read-only re-count (chosen) |
|---|---|---|
| Requests | 1 `GET` + 1 `PUT` of the run bytes | 1 `GET` |
| Seal | names a new run | unchanged |
| Rotating budgets (`Gc.cpp:940-943`) | none in practice: a carried shard has no condemned row (`Gc.cpp:4661`) | none |
| Gives the counts | yes | yes |
| Gives byte sums | no: the run has no sizes | no |

- Where: in `LoadParentRuns`, on the parent runs, after the parent object is loaded. The result completes the parent
  snapshot in memory; the fold then copies it for a carried shard or replaces it for a reduced one. Not between the
  seal write and the commit.
- Reader: `AdoptedRunReader` in report mode, as `previewAdoptedShard` uses it (`InDegree.cpp:1028-1044`). A refusal or
  a failed read leaves the shard unknown and is logged; the round goes on.
- Budget: time. Shards without counts are taken in shard order, continuing after the last one counted. The first
  shard of a round is read to its end; another shard starts only while the budget lasts. Default 10 s, a pool
  configuration field with no user setting, like `gc_stuck_removal_rounds` (`CAS/Pool/CasPool.h:167-169`).
- Only folding rounds write an object, so only they re-count.

**Bound.** At most one folding round per shard without counts. An idle pool folds every
`gc_fold_max_defer_rounds + 1` = 9 ticks, 9 minutes at defaults (`Gc.cpp:377-387`, `:1013-1015`; `CasPool.h:163-166`).
With the default `gc_shards` = 1 (`ContentAddressedSettings.cpp:67`): one folding round, at most 9 minutes plus the
read of one run. The comment at `CasPool.h:164-165` calls that bound inert at `gc_fold_threshold` = 1; the code forces
the fold. Not run.

### 4.3 After a restart or a leader change {#restart}

| Step | Shown |
|---|---|
| first tick, leading or not | the adopted head: every figure the last leader knew (`CAS/Gc/CasGcScheduler.cpp:781`, `:860-867`; a deferring leader follows too, `Gc.cpp:1035-1041`) |
| first folding round as leader | parent loaded (1 `GET`), sums continue, carried shards keep their lines |
| parent absent, undecodable or unbound | counts: re-count, [4.2](#recount). The six sums: unknown until a baseline |

## 5. Error model {#errors}

| What | Effect | Detected | Corrected |
|---|---|---|---|
| chain break: a fold led by a build without the new keys; an object that was never written followed by a restart; an unreadable parent | the six sums become **unknown**, not wrong | absent metric; `WritePoolStatistics` phase row (`Gc.cpp:5449-5452`) gets `gc_shards_without_byte_sums`, `is_manifest_sums_known` | baseline |
| manifest sums trust the `+1` / `-1` history: a manifest counted at its `+1` whose body is gone when its `-1` folds is never subtracted | `manifests_owned*` and `inline_*` too high by that manifest | comparison with `fsck` | rebuild |
| two sizes for one blob ref | shard byte sums unknown | phase row, one log line | rebuild |
| a sum would go below zero | that sum unknown | same | rebuild |
| nominal sizes: a referenced blob whose body is missing still counts | byte sums above the store's | `fsck` `blobs_missing` | data repair |
| another cut than `fsck`: GC counts at the fold cursor and includes unfinished parts (`Gc.cpp:6351-6352`); `fsck` walks committed refs at scan time (`Fsck.cpp:1245`) | differs while writes run | compare only on a quiet pool | none needed |

`blobs_referenced` and `blob_references` are recomputed at every reduce of a shard, so they heal by themselves. The
byte sums do not: nothing in a run gives a size. That is the price of storing no size.

**Comparison with `fsck`**, on a pool with no write in flight and every ref log folded:

| Statistics | `fsck` field (`Fsck.cpp:2184-2187`) |
|---|---|
| `blobs_referenced` | `blobs_referenced` (`Fsck.cpp:1302`) |
| `blob_references` | `blob_references` (`:1303`) |
| `blob_references_payload_bytes` | `referenced_payload_bytes` (`:1304`) |
| `blobs_referenced_payload_bytes + blobs_referenced * blob_header_len` | `blobs_reachable_stored_bytes` (`:1510`), when `blobs_missing` = 0 |
| `manifests_owned`, `inline_payload_bytes` | no field today; the plan adds two counters to the walk at `Fsck.cpp:1282-1306` |

So GC reaches the same numbers `fsck` gets by a full scan, without a scan, given a baseline and an unbroken chain.

## 6. Options considered {#options}

**A. Payload size on the first edge row of each blob in the run (`psize`).** Sums become recomputable at every
reduce and by a read-only pass, so a lost object costs nothing. Older builds skip an unknown key on an edge row
(`CasRecordStreamFormat.cpp:305`) and drop it when they rewrite the shard; the key must not be `size` (`:319-321`). Cost:
13 to 19 B per blob on rows of 100 to 132 B (row sizes from `tmp/gc-bastille/research/observability/STEP7-BLOB-SIZE-IN-GC-STATE.md`,
not re-measured), equal to a size per edge when blobs have one reference. Rejected: the first change to the run since
the format freeze, in the hottest write path, and an existing pool still needs every manifest read once. It is the
fallback if the chain proves fragile in soak.

**B. Size on every edge row.** Rejected by the owner earlier; A is never larger.

**C. Rebuild as the only baseline (chosen for this step).** No new pass. Rejected as the final state: destructive
to bookkeeping, one-shot, and bounded by one hour.

**D. Non-destructive baseline pass (specified, not built).** Two resumable cursors, state on the statistics object.
(1) Blob bytes: per shard, a blob-key cursor; the pass streams the run past the cursor, sends one `HEAD` per
distinct referenced blob, adds `size - blob_header_len` and the size times the in-degree; the reducer applies byte
changes only at or below the cursor. Aligned by construction, since it sizes exactly the blobs of the adopted run.
(2) Manifest sums: a cursor over namespace lives; per life a read-only replay and one `GET` per owned manifest; fold
changes apply only to lives below the cursor. Cost: one `HEAD` per referenced blob and one `GET` per owned manifest,
once; about 500 lines; a missing blob body leaves its shard unknown. Hard part: the replay ends at the log's end,
the fold at its cursor. `recoverRefTableDetailedFromAuthorityBounded` stops by a callback, not at a position
(`CAS/Pool/CasRefProtocol.h:909-913`), so a life is counted only in a round where both ends meet, or the pass
subtracts the records in between.

**E. Rebuild machinery in "count only, adopt nothing" mode.** It yields sums at the replay's cut, while the adopted
runs and the incremental chain sit at the fold cursors. Binding the result needs a position per life in the
statistics object, which is the per-life state already cut. Sorting a size per blob for every shard in one round is
the rebuild's cost without its result. Rejected; D gets the same without a second copy of the runs.

**F. No parent read; start over at every leader change.** Works for counts (re-count). Makes every byte and manifest
sum unknown at each restart, and a baseline per restart is a full scan. Rejected.

**G. Hand the follower's snapshot to the fold instead of a read in the round.** The follower already decodes the
whole object (`Gc.cpp:5329-5337`). It does not cover a server that folds at its first tick after a start. Rejected as
the only mechanism; possible later to save the one `GET`.

**H. Forced reduce of shards without counts.** See [4.2](#recount): twice the I/O, same information.

**I. Per-namespace lines** (the small version's first design). Rejected again: size grows with tables, and an
existing pool still needs a baseline.

**J. Manifest count and bytes from the orphan sweep's listing.** Free and self-healing: `ListedKey` has `size`
(`CAS/Backend/CasRequests.h:168-173`). Another population (present, not owned), one circuit late (1,000 keys per round,
`ContentAddressedSettings.cpp:68`), and no inline bytes. Rejected for now; the candidate if [question 3](#questions) cuts
the intake sums.

**K. `fsck` only.** Exact, any version mix, no GC change; one full scan per reading, lost at restart. It stays the
reference, not the monitor.

## 7. Not included {#not-included}

| Left out | Why |
|---|---|
| size per blob or per edge in runs | new stored state in GC's source of truth; option A is the fallback |
| stored bytes and count of all blobs in the store | needs a `LIST` of `blobs/`; `fsck` has `blobs_listed_stored_bytes` |
| bytes of unreferenced blobs not yet condemned | needs the same `LIST` |
| per-namespace or per-table figures | cardinality; `system.parts` has table sizes |
| bytes of ref logs and of GC's runs and seals | GC's own overhead, not user data; `seal_bytes` is in the phase row |
| in-degree histogram, largest blobs | debug only |
| exact pool-wide duration of the running round | the object is written before the deletes and the commit |
| `fsck` results that survive a restart | a store write from a diagnostic statement |
| automatic rebuild or automatic baseline | a heavy round must be asked for |
| the baseline pass D | [question 1](#questions) |

## 8. Questions for the owner {#questions}

1. **Is "known on a new pool, and on an existing pool after one `SYSTEM CAS GC REBUILD`" enough for the six new sums in
   this step?** Recommendation: yes, and D gets its own spec. Reason: D is two cursors with an alignment problem and
   about as much code as the rest together; no pool has yet asked for byte figures it cannot get from a rebuild or
   from `fsck`. *If no:* D joins this step: plus about 500 lines, one `HEAD` per referenced blob and one `GET` per
   owned manifest once, and a spec round on the replay alignment. A pool whose rebuild does not fit one hour needs D.
2. **May the leader read the parent statistics object once per leadership change, before the fold?** It reverses "no
   parent object is read". Recommendation: yes. *If no:* no sum survives a restart; byte figures then need option A
   or stay in `fsck`, and this step shrinks to the re-count.
3. **Are approximate manifest and inline sums acceptable?** They trust the ref history; the blob sums do not.
   Recommendation: yes, after the plan checks whether the over-count path is reachable ([not verified](#not-verified)).
   *If no:* cut the four keys; option J gives manifest count and bytes; inline bytes stay in the write-time event
   `CASInlineFilesWrittenBytes` (`src/Common/ProfileEvents.cpp:831`).
4. **Two renames, at once, no aliases:** `blobs_condemned_bytes` to `blobs_condemned_stored_bytes`; `fsck`'s
   `referenced_payload_bytes` to `blob_references_payload_bytes`. Recommendation: yes: one quantity, one name, and
   every byte key says `stored` or `payload`. *If no:* the new keys keep the proposed names and the table in
   [5](#errors) stays the mapping.
5. **Should every server show the leader's previous fold duration?** One head key, one fold late. Recommendation:
   yes: dashboards need no leader lookup. *If no:* the duration stays leader-only.

## 9. Test plan {#tests}

Unit (`src/Disks/tests/gtest_cas_gc_pool_statistics.cpp`, `gtest_cas_fold_stats_format.cpp`):

| # | Pin |
|---|---|
| 1 | reducer: `0 -> 1`, `1 -> 2`, `2 -> 1`, `1 -> 0`, removal by retirement, duplicate `+1`, unmatched `-1`; both byte sums against a brute-force count |
| 2 | size conflict and a transition without a size: flag set, no throw, run bytes equal to a run without statistics |
| 3 | `continueFrom`: known parent; no parent run; carried; underflow; one unknown shard hides both totals |
| 4 | intake: a held record adds nothing; an aborted ref fold adds nothing; a life walked twice counts once |
| 5 | parent load: bound object continues; 404, undecodable, wrong checksum start over; no read while a bound snapshot is held |
| 6 | parent load is before the seal write: a slow statistics `GET` delays no request between the seal and the commit |
| 7 | re-count: a carried shard gets the counts of a brute-force scan; budget stops after the first shard; rotation covers all shards; a corrupt run leaves the shard unknown and the round commits |
| 8 | rebuild with several flushes per shard: sums equal a single-flush rebuild |
| 9 | codec: new keys round-trip; an object without them reads as unknown; a build without them skips them (fixture bytes) |
| 10 | golden bytes of run and seal unchanged with the size field in `BlobDelta` |

Integration, one test, seconds (`tests/integration/test_cas_shared_pool`): two servers, new pool, inserts with a
duplicate part and a small inline part; stop the leader; the other server shows the same six sums at its first tick
and after its first fold; `SYSTEM CAS FSCK` on the quiet pool matches the table in [5](#errors).

Stateless: extend `05824_cas_pool_statistics_metrics`: every new key is non-NULL after the first fold of a new pool.

Soak (`utils/ca-soak`, parser in `soak/fsck.py`): at each quiescent point, the four rows of the `fsck` table must
match exactly or be `NULL`; a non-`NULL` mismatch fails the scenario. S59 (rebuild under load) also asserts that the
six sums are known after the rebuild round.

A/B before merge, on `utils/ca-soak/gc-bench`: reduce time and peak memory with the larger `BlobDelta`.

## 10. Task split {#tasks}

| # | Task | Depends on |
|---|---|---|
| T1 | parent object load in `LoadParentRuns`; tests 5, 6 | question 2 |
| T2 | read-only re-count with a time budget; test 7; docs of the bound | T1 |
| T3 | `payload_bytes` on `BlobDelta` and `BlobSourceRetirement`; reducer sums; tests 1, 2, 10; A/B | none |
| T4 | shard line and head keys, `continueFrom`, metrics, `system.cas_gc` columns; tests 3, 9 | T3 |
| T5 | intake manifest and inline sums; test 4; check of the sweep ordering | question 3 |
| T6 | rebuild writes all sums; test 8; S59 assertion | T3, T5 |
| T7 | two `fsck` counters, soak comparison, integration test, user docs (`monitoring.md`, `cas_gc.md`) | T4 to T6 |
| T8 | renames; previous fold duration | questions 4, 5 |
| later | baseline pass D, own spec | question 1 |

## 11. Not verified {#not-verified}

- No build, no test. Every statement is from reading code at `6ecbefac7c3d`.
- `sizeof(BlobDelta)` with the new field, and its effect on reduce time and memory.
- Whether a manifest counted at its `+1` can lose its body before its `-1` folds. Read: the sweep keeps a manifest
  that a committed ref or a precommit owns (`CasOrphanManifestSweep.cpp:649`). Not read: what protects a manifest whose
  removal is appended but not yet folded.
- That the orphan sweep is the only producer of `BlobSourceRetirement` besides tests: one site found by `grep`.
- The idle-pool bound of 9 ticks: from `shouldDeferRound`, against the comment at `CasPool.h:164-165`.
- A `gc/state` minted at generation 0 over a pool with history (`Gc.cpp:6221-6224`): the "first fold starts from zero"
  rule must not apply there. The condition that tells the two apart is not designed.
- Run row sizes and the behaviour of 26.6 and 26.8 builds: taken from the small version's spec and the size study.
- `fsck` reads committed refs only: seen at `Fsck.cpp:1245`; its handling of unfinished parts elsewhere was not traced.
- Option A on the first edge row only: from reading the merge loop (`InDegree.cpp:964-1009`); the size study argued it
  needs held rows.
- Request rates for the rebuild and for D: none measured.
