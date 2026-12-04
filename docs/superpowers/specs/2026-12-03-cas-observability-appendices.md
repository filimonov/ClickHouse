# CAS observability: appendices A to G {#cas-observability-appendices}

These appendices apply draft 5 of `docs/superpowers/specs/2026-12-03-cas-observability-design.md` (decisions D1 to D9, rules R1 to R4, glossary, order of work) to the inventory in `tmp/gc-bastille/research/observability/`, and the findings of `tmp/gc-bastille/review/observability/astra_r1.findings.txt` and `astra_r2.findings.txt`.

- Reference tree: `8a212b543b62` (head of https://github.com/Altinity/ClickHouse/pull/3000). `file:line` cites are in that tree.
- Path shorthand: `CAS/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.
- Stabilization branch: `work/antalya-26.8/cas-stabilization-small-2` at `becd37dbdf99`. It does not contain `8a212b543b62`; the merge base is `c4d694a2e371`.
- "Inference" marks a statement not read from code.
- Reviewer findings that are not applied are listed in [Reviewer findings not applied](#rp-not-applied). Problems of the rules of draft 5 are in [Rule problems](#rule-problems).

## Appendix A: events {#appendix-a}

### Summary {#a-summary}

| Fate | Events | Meaning |
|---|---|---|
| `keep` | 4 | stays in `system.events` under its name |
| `rename` | 78 | stays under a new name: 28 request events become request cells, 50 others; 7 relink events merge into 1, so 72 names result |
| `merge` | 26 | counted by the request cell named in the row; the old split is a label of `cas_requests_total` |
| `family` | 7 | only label values of `cas_requests_total` |
| `phase_metrics` | 24 | a key of `cas_gc_log.phase_metrics`, or a round column where noted |
| `cas_log` | 19 | a row type of `system.cas_log` carries the fact |
| `test-only` | 29 | the product stops exposing it |
| `delete` | 29 | alias, duplicate or dead counter |
| total | 216 | 210 of `events.tsv` plus 6 of the stabilization branch |

- **After the change `system.events` has 88 CAS events**: 33 request cells (rule R2.2) and 55 others. The cells are listed in [Request cells](#a-cells).
  - 76 have a predecessor: 4 kept names and 72 renamed names.
  - 12 have none: `CASIntentHeadRequests`, the four `CASServerRoot*Requests`, `CASBlobsWritten`, `CASBlobsWrittenBytes`, `CASBlobsReusedBytes`, `CASManifestsWritten`, `CASInlineFilesWrittenBytes`, `CASBlobsDeletedBytes`, `CASManifestsDeleted`.
- No new name equals an old one: every cell ends in `Requests`. Step 3 registers every new name, renamed ones included, next to the old names; step 5 removes the old names. The one exception is `CASGCStuckRemovals`, removed in step 7, when its replacement `CASNamespacesStuckRemoving` exists.
- The request table has 71 old names: 66 of `cas_event_table` (6 classes by 11 operations), 4 `CASBlobIntent*`, and `CASBulkDeleteRequests` (`CAS/Backend/CasInstrumentedBackend.cpp:96-126`, `:176`).
  - 16 of them never count: 6 `*CompareSwap` (no call site passes `CasOp::Cas`, `CasInstrumentedBackend.h:50-52`) and 11 `CASServer*` (`classifyCasNs` never returns the class, `CasInstrumentedBackend.cpp:128-160`); `CASServerCompareSwap` is in both sets.
  - 2 more never count in a server: `CASBlobGet`, `CASBlobGetStream` (see [Request cells](#a-cells)).
  - The other 53 become 28 cells: 28 `rename`, 25 `merge`.
- 44 of the 216 events have no reader in the test and tool directories.

### How readers were counted {#a-readers}

- `git grep` for the exact name, untruncated.
- `src/Disks/tests`, `tests/queries`, `tests/integration`: tree `8a212b543b62`. The six stabilization events: tree `becd37dbdf99`.
- `utils/ca-soak`, `utils/cas-yardstick`: these directories do not exist in `8a212b543b62`. They were read at `cas-gc-rebuild` `de01b6d0c7f2` of the `master` worktree.
- Letters in the table: `g` = `src/Disks/tests`, `i` = `tests/integration`, `q` = `tests/queries`, `s` = `utils/ca-soak`, `y` = `utils/cas-yardstick`.
- Three `LIKE` patterns are counted for every event they match: `CASRelinkConfirmRefused%` (`test_cas_gcs_relink_liveness`), `CASBlob%` (soak cards `s49`, `s50`), `CASBlobPut%` (`smoke_relink_validate.sh`).
- Not counted: readers of every CAS event at once (`LIKE 'CAS%'` in `observe.py`, `dump_cas_metrics.py`, `gc-ab/run-stand.sh`, `smoke_relink_validate.sh`). They keep working after a rename.
- Counts include documentation and reference data files inside those directories (`README.md`, `BACKLOG.md`, `samples.tsv`).

### Request cells {#a-cells}

Rule R2.2: one event `CAS<Object><Request>Requests` per cell that can count. 33 of the 35 cells have a producer in a server.

`Object` is decided by `classifyCasNs` from the key (`CasInstrumentedBackend.cpp:128-160`). One branch is new: `gc/server-roots/` is tested before `gc/`. The enum already has the class (`CasNs::Server`, `CasInstrumentedBackend.h:28-37`).

| `Object` | Keys | Old class |
|---|---|---|
| `Blob` | `blobs/` (bodies and legacy `.meta` markers) | `Blob` |
| `Manifest` | `cas/manifests/` | `Manifest` |
| `Ref` | `cas/ns/` (ref logs, snapshots, checkpoints, namespace files), `roots/` | `Root` |
| `Intent` | `blob-intents/` | `BlobIntent` |
| `ServerRoot` | `gc/server-roots/<server_root_id>/`: owner, epoch, and the mount slot with its lease | `Gc` today; `Server` was meant for it and never counts |
| `GCState` | the rest of `gc/`: `gc/state`, `gc/hb`, `gc/maintenance_state`, `gc/gen/` | `Gc` |
| `Other` | `cas/ref_catalog`, `_pool_meta`, `_probe/`, `staging/`, a key outside the pool prefix | `Other` |

`roots/<server_root_id>/` (loose objects of a mount point, such as the access check file) stays in `Ref`, where the old `Root` class has it.

`Request` is the backend call (`CasInstrumentedBackend.h:99-159`).

| `Request` | Backend calls | Old operations |
|---|---|---|
| `Put` | `write` with or without an expected value, `publish` | `Put`, `PutDeduplicated`, `Overwrite`, `CompareSwapConflict` |
| `Head` | `head` | `Head`, `HeadMiss` |
| `Get` | `read`, `stream` | `Get`, `GetStream` |
| `Delete` | `remove`, `removeManyWriteOnce` | `Delete`, and `CASBulkDeleteRequests` |
| `List` | `list` | `List` |

Producers per cell. One site is cited per cell; it is not the full list.

| `Object` | `Put` | `Head` | `Get` | `Delete` | `List` |
|---|---|---|---|---|---|
| `Blob` | publication (`CAS/Pool/CasPartWriteTxn.cpp:532`) | writer probe (`CasPartWriteTxn.cpp:419`), GC (`CAS/Gc/CasGc.cpp:2684`) | **no cell** | GC conditional delete (`CasGc.cpp:681`) | `SYSTEM CAS FSCK` only (`CAS/Tools/CasFsck.cpp:1435`); GC never lists `blobs/` |
| `Manifest` | part write (`CasPartWriteTxn.cpp:773`, the event of the write) | orphan sweep (`CasGc.cpp:1663`), rollback (`CasPartWriteTxn.cpp:1338`) | manifest reader (`CAS/Pool/CasManifestReader.cpp:56`) | batch delete (`CasGc.cpp:1597-1609`), orphan delete (`:1667`) | orphan sweep page (`CAS/Gc/CasOrphanManifestSweep.cpp:736`) |
| `Ref` | ref-log append, snapshot, checkpoint | namespace cleanup (`CAS/Gc/CasNamespaceJanitor.cpp:167`), `roots/` probe (`CAS/Pool/CasPlainObjects.cpp:94`) | recovery (`CAS/Pool/CasRefProtocol.cpp:1053`), fold read-ahead (`CAS/Gc/CasGcReadAhead.cpp:189`) | ref cleanup batches (`CasGc.cpp:5038`), namespace cleanup (`CasNamespaceJanitor.cpp:34`, `:193`) | the round's ref listing (`CasGc.cpp:5387`), namespace cleanup page (`CasNamespaceJanitor.cpp:76`) |
| `Intent` | GC intent write, mount probe (`CAS/Backend/CasProbe.cpp:309`) | only the cleanup of a failed mount probe (`CasProbe.cpp:91`, called at `:333`) | writer (`CasPartWriteTxn.cpp:79`), mount probe | batch delete (helper at `CasGc.cpp:617`) | intent sweep page (`CasGc.cpp:4421`) |
| `ServerRoot` | lease renewal and claim (`CAS/Pool/CasServerRoot.cpp:672`) | the epoch object (`CasServerRoot.cpp:614`) | the mount slot (`CasServerRoot.cpp:613`, `CAS/Pool/CasMountRuntime.cpp:119`), the owner (`CasServerRoot.cpp:441`) | **no cell** | the mount slots of the pool, by GC (`CasServerRoot.cpp:1354-1355`) |
| `GCState` | `gc/state`, seal, runs, heartbeat | `gc/state` (`CasGc.cpp:4320`), runs of a seal (`:5556`) | `gc/state` (`CasGc.cpp:6134`), seal (`:5342`), `gc/hb` (`:6228`) | generation prune (`CasGc.cpp:5129`) | generations (`CasGc.cpp:1966`, `:2089`) |
| `Other` | catalog, `_pool_meta`, capability probe | capability probe (`CasProbe.cpp:209`); `cas-migrate-pool` (`CAS/Tools/CasMigratePool.cpp:389`) | catalog (`CAS/Pool/CasRefCatalog.cpp:51`), `_pool_meta` (`CAS/Pool/CasPool.cpp:672`), staged upload stream (`CAS/ContentAddressedTransaction.cpp:518`) | probe cleanup (`CasProbe.cpp:92`), `staging/` of a removed member (`CAS/Tools/CasDecommission.cpp:461`) | capability probe (`CasProbe.cpp:77`), `staging/` of a removed member |

Notes:

- **No `CASBlobGetRequests`.** No server call site passes a blob key to `read` or `stream`: `git grep` for `blobKey(` and `blobMetaKey(` finds only `head`, `remove` and `publish` uses, and `blobMetaKey` has no caller. Blob data is read by the object-storage disk, outside the instrumented backend. The soak cards say so (`utils/ca-soak/scenarios/cards/s06_s08_manifest_parts.py:208-211`). Today `CASBlobGet` counts only in the process of `cas-inspect <blob key>` (`programs/disks/CommandCaInspect.cpp:52`).
- **No `CASServerRootDeleteRequests`.** No call site removes a key under `gc/server-roots/`: a removed member's owner object is rewritten, not deleted (`CAS/Tools/CasDecommission.cpp:147`). Inference: found by `git grep` for removes of `ownerKey`, `epochKey`, `mountKey` and the two prefixes.
- `CASIntentHeadRequests` counts in one error path only. It is registered because rule R2.2 asks for every cell that can count.
- `CASBlobListRequests` counts in a server only under `SYSTEM CAS FSCK`. The tools (`cas-fsck`, `cas-migrate-pool`) count it in their own process, which no `system.events` shows.
- With `ServerRoot` apart, `CASGCStatePutRequests` no longer grows on servers that never run GC: lease renewals are `CASServerRootPutRequests`.
- For `blob-intents/` keys the old table sends `Overwrite`, `CompareSwapConflict`, `Head`, `HeadMiss` and `GetStream` to `CASOther*` (`CasInstrumentedBackend.cpp:122-124`). The cells count them under `Intent`.
- Inference: some merged old names may also never count (`CASManifestOverwrite`: a manifest key is create-only). They merge into a live cell, so the question does not change the set.

**Counting boundary of a cell (R2.4).** A cell counts one for each call of the backend, when the call returns or throws.

- Requests sent, whatever the answer (R2.2). Attempts, not completed work: a request sent again is another call. `CASRequestsRetried` counts the resends of writes.
- Every answer counts: found or not, written or refused by a condition, failed. Today a call that throws counts nothing (`CasInstrumentedBackend.h:97-103`); this is the one change of the boundary. The answer is the `outcome` label of the family.
- `Delete` counts requests. A batch delete of up to 1000 keys counts 1; today each key counts (`CasInstrumentedBackend.cpp:173-178`). A batch whose keys are of one object counts in that object's cell. A batch of mixed objects counts once, in `CASOtherDeleteRequests`. Every production caller builds a batch from one listing or one plan, so mixed batches come from tests only (`src/Disks/tests/gtest_cas_bulk_delete_backend.cpp:131-141`). Inference for the generation prune: its keys are all under `gc/gen/`.
- A streamed read counts when the stream is acquired. A failure while the body is read is not a second count.
- A failed GC round contributes every call it made. The counts are in the `ProfileEvents` of its `RoundFinish` row.
- Local and in-memory backends count the same way: the decorator wraps every backend (`CAS/Pool/CasPool.cpp:457`, `:666`, `:1082`; `CasInstrumentedBackend.h:10-16`).

**Outcome cells.** Rule R2.3 keeps none of them as an event. The outcomes are labels of `cas_requests_total`.

| Old outcome events | Kept as an event? | Why |
|---|---|---|
| `CAS<X>HeadMiss` (5) | no | The per-query question "did this `INSERT` upload or reuse" is answered by `CASBlobsWritten` and `CASBlobsReused`. No alert reads a miss count. |
| `CAS<X>PutDeduplicated` (5) | no | A lost create race. Per server it is `outcome="exists"`. |
| `CAS<X>CompareSwapConflict` (5), `CASRequestConflictPause`, `CASRefCatalogConflictPause` | no | Contention on a shared object. Per query the cost is `CASNamespaceCatalogQueueWaitMicroseconds` and `CASRequestsRetried`. |
| `CASRequestRefused`, `CASConditionalWriteDefiniteFailure`, `CASRefAppendDefiniteFailure` | no | The refusal becomes an exception; `system.errors` and the query log have it. |
| `CASConditionalWriteUnresolved`, `CASRefCatalogFaultPause` | no | The unresolved write ends in `CASWritesGivenUp` (kept) or is settled by a read (`CASWriteResolutionReads`, kept). |

Outcome events outside the request table that R2.3 keeps, each with its alert or diagnosis:

| Event | Alert or diagnosis |
|---|---|
| `CASRequestsRetried`, `CASBlobUploadsRetried`, `CASRefTableRecoveriesRetried` | per query: why an `INSERT` or a table load was slow without failing |
| `CASBlobUploadsFailed`, `CASWritesGivenUp`, `CASRetryLaterErrors` | alert: writes fail |
| `CASBlobDeletesFailed` | alert: GC rounds fail on deletes |
| `CASMountRemountsFailed`, `CASMountLeasesLost` | alert: the disk is not writable |
| `CASRelinkConfirmationsUnknown` | alert: fetches fall back to a full copy |
| `CASPartFolderCacheMisses`, `CASManifestDecodeCacheMisses` | cache sizing; upstream pairs `Hits` with `Misses` (R2.1) |

### What the tests read after the change {#a-tests-after}

By fate:

| Fate | Readers in `src/Disks/tests` | Readers in `tests/queries`, `tests/integration`, soak, yardstick |
|---|---|---|
| `keep`, `rename` | the name | the name, per query from `system.query_log.ProfileEvents` |
| `merge` | the cell, or the family through `DimensionalMetrics` for the outcome | the cell per query; the family per server for the outcome |
| `family` | the family through `DimensionalMetrics` | `system.dimensional_metrics` |
| `phase_metrics` | the phase sink of `Gc` (`setPhaseSink`) | `system.cas_gc_log`, `phase_metrics` of the phase row |
| `cas_log` | the event sink of the test | `system.cas_log` rows, by `query_id` where a query makes the row |
| `test-only` | stated per row | stated per row |
| `delete` | the event it duplicates | the event it duplicates |

A reader moves to the cell at any time between step 3 and step 5: both names exist in that window.

The four stateless tests, read at `8a212b543b62`. All use `object_storage_type = local`, so only backend-independent events can keep them.

| Test | Assertion today | After the change | Kept? |
|---|---|---|---|
| `05396_cas_root_put_per_insert.sh:23` | `CASRootPut` of each of 3 inserts is 3 | `CASRefPutRequests` is 3 | yes. Stricter: the cell also counts a conditional replace, so a checkpoint write would show as 4. |
| `05485_cas_ref_append_requests.sh:36-39` | per query: `CASRootOverwrite` + `CASRootCompareSwapConflict` = 0, `CASRootGet` = 0, `CASRootPut` = 3, `CASOtherGet` = 0 | `CASRefPutRequests` = 3, `CASRefGetRequests` = 0, `CASOtherGetRequests` = 0 | yes. "No `_ckpt` write" and "three creates" become one number: a fourth write of any kind fails the reference. The failure no longer says which kind. |
| `05485_cas_ref_append_requests.sh:45-46` | `CASManifestGet` + `CASManifestGetStream` = 0, `CASManifestPut` = 1 | `CASManifestGetRequests` = 0, `CASManifestPutRequests` = 1 | yes |
| `05486_cas_blob_intent_requests.sh:124-134` | tuple (`CASBlobHeadMiss`, `CASBlobHead`, `CASBlobIntentGet`, `CASBlobPut`, `CASBlobReuseIntentPresent`, `CASBlobBodyPutAvoided`) in four cases: `(N,0,0,N,0,0)`, `(0,N,N,0,0,N)`, `(0,N,N,N,N,0)`, `(N,0,0,N,0,0)` | tuple (`CASBlobHeadRequests`, `CASIntentGetRequests`, `CASBlobPutRequests`, `CASBlobsWritten`, `CASBlobsReused`): `(N,0,N,N,0)`, `(N,N,0,0,N)`, `(N,N,N,N,0)`, `(N,0,N,N,0)` | yes. The four cases stay distinct. Hit against miss is read from `CASIntentGetRequests`: the writer reads the intent only after a `HEAD` hit (`05486:7-8`). "Reused over an intent" is `CASIntentGetRequests` = N with `CASBlobsWritten` = N; the `BlobWrite` rows of the query with `reason_code` = `IntentPresent` count it (B.8). |
| `05486_cas_blob_intent_requests.sh:51-56` | columns `acquired_lease`, `entries_*` of `SYSTEM CAS GC RUN`, with the compatibility names | `status`, `blobs_condemned`, `blobs_scheduled_for_deletion`, `blobs_deleted` | yes; the compatibility check goes with the names (Appendix E.2). Note: `entries_bodies_deleted` counts answered deletes; `blobs_deleted` counts bodies confirmed absent. Equal in this test: nothing is replaced. |
| `05053_cas_part_file_probes_no_list.sh:38-44` | `CASRootList` of `ATTACH` of 200 parts equals that of 20 parts, is below 20, is above 0 | `CASRefListRequests` | yes |

Integration and gtest readers of request events:

| Reader | Assertion today | After the change |
|---|---|---|
| `tests/integration/test_cas_blob_intent_migration/test.py:351-365` | `CASBlobHead` + `CASBlobHeadMiss` = blobs; hits > 0; `CASBlobReuseIntentPresent` = hits; `CASBlobIntentGet` = hits; `CASBlobPut` = blobs; second insert: hits = blobs, misses = 0, `CASBlobIntentGet` = blobs, `CASBlobPut` = 0 | `CASBlobHeadRequests` = blobs; `CASIntentGetRequests` > 0 stands for the hits; `CASBlobPutRequests` = blobs; second insert: `CASIntentGetRequests` = blobs, `CASBlobPutRequests` = 0, `CASBlobsReused` = blobs. `CASBlobReuseIntentPresent` becomes the count of the query's `BlobWrite` rows with `reason_code` = `IntentPresent` (B.8). The check at `:358` compares body tokens and reads no event. |
| `tests/integration/test_cas_s3/test.py:105-139` | fresh: `CASBlobHeadMiss` = `CASBlobUploadFanoutTasks` = `CASBlobPut`, `CASBlobIntentGet` = 0; duplicate: `CASBlobHead` = tasks, misses = 0, `CASBlobPut` = 0, `CASBlobBodyPutAvoided` = hits = `CASBlobIntentGet` | fresh: `CASBlobHeadRequests` = `CASBlobPutRequests` = `CASBlobsWritten`, `CASIntentGetRequests` = 0; duplicate: `CASBlobHeadRequests` = `CASBlobsReused` = `CASIntentGetRequests`, `CASBlobPutRequests` = 0. `CASBlobHeadRequests` replaces the task count: one `HEAD` per distinct blob of a part. |
| `tests/integration/test_gcs_live/test.py:622-626`, `:1130` | `CASBlobHead` + `CASBlobHeadMiss` = tasks; duplicate: hits > 0 | `CASBlobHeadRequests` > 0 and `CASBlobsWritten` + `CASBlobsReused` = `CASBlobHeadRequests`; duplicate: `CASBlobsReused` > 0 |
| `tests/integration/test_cas_replicated_relink/test.py:187` | server total of `CASBlobPut` does not grow | `CASBlobPutRequests` does not grow. It also counts a write that finds the body present; a relink sends no write at all, so the check holds. |
| `tests/integration/test_cas_gc_bulk_delete/test.py:59` | `CASBulkDeleteRequests` against `DiskS3DeleteObjects` of the query | `CASManifestDeleteRequests` against `DiskS3DeleteObjects` |
| `tests/integration/test_cas_mount_renewal_retry` | `CASMountRenewalAttempts` exceeds the renewals when faults are injected | `CASServerRootPutRequests`, and the `attempts` of the `MountLeaseRenew` rows. Not read for this appendix; inference from the name. |
| `src/Disks/tests/gtest_cas_backend.cpp:557-609` | one `put` gives `CASBlobPut` 1, a second gives `CASBlobPutDeduplicated` 1; `CASBlobHead` 1, `CASBlobHeadMiss` 1; `CASGCPut` 1 | `CASBlobPutRequests` 2, `CASBlobHeadRequests` 2, `CASGCStatePutRequests` 1; the outcome split from `cas_requests_total` through `DimensionalMetrics` |
| `src/Disks/tests/gtest_cas_bulk_delete_backend.cpp:131-141` | one batch of 3 manifest keys and 1 ref key: `CASBulkDeleteRequests` 1, `CASManifestDelete` 3, `CASRootDelete` 1 | a mixed batch: `CASOtherDeleteRequests` 1. Lost: keys per object in one batch. The test asserts the keys are gone from the in-memory backend instead. |
| `src/Disks/tests/gtest_cas_gc_manifest_bulk_delete.cpp:89-96` | `CASBulkDeleteRequests` grows by 3 | `CASManifestDeleteRequests` grows by 3 |
| `src/Disks/tests/gtest_cas_observability.cpp:647-676` | intent key: `CASBlobIntentPut` 2, `CASBlobIntentGet` 3, `CASBlobIntentList` 1, `CASBlobIntentDelete` 1; `CASBlob*` and `CASOtherPutDeduplicated` 0 | `CASIntentPutRequests` 2, `CASIntentGetRequests` 3, `CASIntentListRequests` 1, `CASIntentDeleteRequests` 1; `CASBlobPutRequests`, `CASBlobDeleteRequests`, `CASBlobListRequests`, `CASOtherPutRequests` 0. The `CASBlobGet` line goes with the event. |

None of these was rewritten or run.

### All 216 events {#a-all-events}

Column "New name, labels or new home":

- `rename`, `merge` of a request event: the cell, then the family labels as `object` / `request` / `outcome`.
- `family`: the labels only.
- `test-only`: what the tests read instead. `delete`: what the event duplicates.

| # | Event | Fate | New name, labels or new home | Audience | Tests that read it today | Note |
|---|---|---|---|---|---|---|
| 1 | `CASBlobPut` | `rename` | `CASBlobPutRequests`; family `blob` / `put` / `ok` | operator | 27 (g2 i3 q1 s16 y5): `gtest_cas_backend.cpp`, `test_cas_blob_intent_migration`, `05486_cas_blob_intent_requests.sh` | the cell counts every write request sent, with or without a condition, whatever the answer |
| 2 | `CASBlobPutDeduplicated` | `merge` | `CASBlobPutRequests`; family `blob` / `put` / `exists` | support | 13 (g1 s12): `gtest_cas_backend.cpp`, `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s01_s02_huge_blob.py` |  |
| 3 | `CASBlobOverwrite` | `merge` | `CASBlobPutRequests`; family `blob` / `compare_and_swap` / `ok` | support | 2 (s2): `ca-soak/scenarios/cards/s49_kill_insert_mid_upload.py`, `ca-soak/scenarios/cards/s50_timeout_insert_mid_upload.py` |  |
| 4 | `CASBlobCompareSwap` | `delete` | never counts: no call site passes the operation (`CasInstrumentedBackend.h:50-52`) | support | 2 (s2): `ca-soak/scenarios/cards/s49_kill_insert_mid_upload.py`, `ca-soak/scenarios/cards/s50_timeout_insert_mid_upload.py` | dead cell of the request table |
| 5 | `CASBlobCompareSwapConflict` | `merge` | `CASBlobPutRequests`; family `blob` / `compare_and_swap` / `conflict` | support | 2 (s2): `ca-soak/scenarios/cards/s49_kill_insert_mid_upload.py`, `ca-soak/scenarios/cards/s50_timeout_insert_mid_upload.py` |  |
| 6 | `CASBlobHead` | `rename` | `CASBlobHeadRequests`; family `blob` / `head` / `ok` | support | 21 (g1 i3 q1 s11 y5): `gtest_cas_backend.cpp`, `test_cas_blob_intent_migration`, `05486_cas_blob_intent_requests.sh` | the cell counts every `HEAD` sent, found or not |
| 7 | `CASBlobHeadMiss` | `merge` | `CASBlobHeadRequests`; family `blob` / `head` / `miss` | support | 16 (g1 i3 q1 s6 y5): `gtest_cas_backend.cpp`, `test_cas_blob_intent_migration`, `05486_cas_blob_intent_requests.sh` |  |
| 8 | `CASBlobPublishAttemptFailed` | `rename` | `CASBlobUploadsRetried` | support | 3 (g1 s2): `gtest_cas_blob_publish_transport.cpp`, `ca-soak/scenarios/cards/s49_kill_insert_mid_upload.py`, `ca-soak/scenarios/cards/s50_timeout_insert_mid_upload.py` | R2.3 (retry): explains a slow `INSERT` that did not fail. Semantic change: counted when an upload is sent again. Today the last failed attempt counts too (`CAS/Pool/CasPartWriteTxn.cpp:116`) |
| 9 | `CASBlobPublishGaveUp` | `rename` | `CASBlobUploadsFailed` | operator | 2 (s2): `ca-soak/scenarios/cards/s49_kill_insert_mid_upload.py`, `ca-soak/scenarios/cards/s50_timeout_insert_mid_upload.py` | a part write failed after retries |
| 10 | `CASBlobBodyPutAvoided` | `rename` | `CASBlobsReused` | operator | 16 (g1 i2 q1 s12): `gtest_cas_upload_detached.cpp`, `test_cas_blob_intent_migration`, `05486_cas_blob_intent_requests.sh` | also counts the trusted adoptions of `CASBlobAdoptTrusted` |
| 11 | `CASBlobUploadFanoutBatches` | `test-only` | tests read `CASManifestsWritten` (parts published) | support | 3 (s3): `ca-soak/scenarios/cards/s41_wide_insert_baseline.py`, `ca-soak/scenarios/cards/s49_kill_insert_mid_upload.py`, `ca-soak/scenarios/cards/s50_timeout_insert_mid_upload.py` | upload pool mechanics |
| 12 | `CASBlobUploadFanoutTasks` | `test-only` | tests read `CASBlobHeadRequests`: one `HEAD` per distinct blob of a part (`test_cas_s3/test.py:105-111`) | support | 6 (i3 s3): `test_cas_blob_intent_migration`, `ca-soak/scenarios/cards/s41_wide_insert_baseline.py`, `test_cas_s3` | upload pool mechanics |
| 13 | `CASRefBatchFlushes` | `rename` | `CASRefLogRecordsWritten` | operator | 6 (g1 s5): `gtest_cas_ref_chunked_flush.cpp`, `ca-soak/scenarios/BACKLOG.md`, `ca-soak/scenarios/cards/s06_s08_manifest_parts.py` | one committed flush writes one ref-log record |
| 14 | `CASRefBatchedMutations` | `rename` | `CASRefMutationsWritten` | support | 5 (g1 s4): `gtest_cas_ref_chunked_flush.cpp`, `ca-soak/scenarios/BACKLOG.md`, `ca-soak/scenarios/cards/s06_s08_manifest_parts.py` | with `CASRefLogRecordsWritten` gives the batch size, which explains ref write latency |
| 15 | `CASRefBatchScopeCuts` | `test-only` | gtest counts ref-log `PUT`s of its counting backend | support | 1 (g1): `gtest_cas_ref_writer.cpp` | batching mechanics |
| 16 | `CASRefQueueWaitMicroseconds` | `keep` |  | support | 8 (s3 y5): `ca-soak/scenarios/BACKLOG.md`, `cas-yardstick/reference/2026-09-30-647dbf9dfe9/samples.tsv`, `ca-soak/scenarios/README.md` | time `INSERT`s wait for the ref log queue |
| 17 | `CASHotKeyQueueWaitMicroseconds` | `rename` | `CASNamespaceCatalogQueueWaitMicroseconds` | support | 6 (g1 y5): `gtest_cas_hot_keys.cpp`, `cas-yardstick/reference/2026-09-30-647dbf9dfe9/samples.tsv`, `cas-yardstick/reference/2026-09-30-647dbf9dfe9/summary.tsv` | explains slow DDL when many tables change the catalog. The only user of the queue is the catalog (`CAS/Pool/CasRefCatalog.cpp:218`) |
| 18 | `CASHotKeyCacheStarts` | `test-only` | gtest counts reads of the key in its counting backend | support | 1 (g1): `gtest_cas_hot_keys.cpp` | queue mechanics |
| 19 | `CASHotKeyReadStarts` | `test-only` | gtest counts reads of the key in its counting backend | support | 3 (g3): `gtest_cas_hot_keys.cpp`, `gtest_cas_pool.cpp`, `gtest_cas_ref_catalog.cpp` | queue mechanics |
| 20 | `CASHotKeyCacheVerdictsReread` | `test-only` | gtest: counting backend; soak `s53`: `CASOtherGetRequests` of the query | support | 3 (g2 s1): `gtest_cas_hot_keys.cpp`, `ca-soak/scenarios/cards/s53_ddl_storm_shared_catalog.py`, `gtest_cas_ref_catalog.cpp` | queue mechanics |
| 21 | `CASRefRecoveryRestarts` | `test-only` | gtest: recovery hook; the terminal case stays in `CASRefLogStreamHoles` | support | 2 (g2): `gtest_cas_ref_recovery_cas_walk.cpp`, `gtest_cas_ref_wedge_every_attempt.cpp` | recovery walk internals |
| 22 | `CASRefRecoveryRetries` | `rename` | `CASRefTableRecoveriesRetried` | support | 4 (g3 i1): `gtest_cas_ref_recovery_cas_walk.cpp`, `test_cas_request_window`, `gtest_cas_ref_writer.cpp` | R2.3: explains slow table startup during store errors; no log row |
| 23 | `CASRefAppendWedged` | `rename` | `CASRefLogWritesBlocked` | operator | 8 (g2 i1 s5): `gtest_cas_ref_chunked_flush.cpp`, `test_cas_request_window`, `ca-soak/scenarios/README.md` | writes to the namespace fail until the uncertain append is settled |
| 24 | `CASRefAppendPreAttemptRefused` | `test-only` | soak reads `CASRetryLaterErrors`, which counts the error this refusal becomes | support | 3 (s3): `ca-soak/soak/run.py`, `ca-soak/soak/signals.py`, `ca-soak/tests/test_checkpoint_signal_capture.py` | refusal variant (R2.3) |
| 25 | `CASRefAppendUnwedged` | `rename` | `CASRefLogWritesResumed` | support | 2 (s2): `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s42_alloc_faults.py` | the only record that a block ended: no `cas_log` row exists for it |
| 26 | `CASRefAppendDefiniteFailure` | `family` | `ref` / `put` / `refused` | support | 3 (g1 s2): `gtest_cas_ref_wedge_every_attempt.cpp`, `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s42_alloc_faults.py` |  |
| 27 | `CASRefAppendTombstoneWritten` | `test-only` | gtest: counting backend; soak `s38`: `cas-inspect` of the tombstone key (inference) | support | 2 (g1 s1): `gtest_cas_ref_recovery_cas_walk.cpp`, `ca-soak/scenarios/cards/s38_late_put_injection.py` | epoch fencing step |
| 28 | `CASRefAppendSealRejected` | `test-only` | gtest: lane hook; soak signals read `CASMountLeasesLost` | support | 3 (g1 s2): `gtest_cas_ref_wedge_every_attempt.cpp`, `ca-soak/soak/signals.py`, `ca-soak/tests/test_signals.py` | the deposed writer shows as a lost mount |
| 29 | `CASRefAppendOccupantUnreadable` | `rename` | `CASRefLogConflictingObjectsUnreadable` | support | 1 (g1): `gtest_cas_ref_wedge_every_attempt.cpp` | sustained growth can hide a breach of write exclusivity; nothing else records it |
| 30 | `CASRelinkConfirmRefusedRefMutationInFlight` | `rename` | `CASRelinkConfirmationsUnknown` (7 merged into 1); family `cas_relink_confirmations_total` `unknown` / `ref_mutation_in_flight` | support | 2 (g1 i1): `gtest_cas_confirm_exact_ref.cpp`, `test_cas_gcs_relink_liveness` | R2.3: alert on fetches that fall back to a copy |
| 31 | `CASRelinkConfirmRefusedLaneWedged` | `rename` | `CASRelinkConfirmationsUnknown` (7 merged into 1); family `cas_relink_confirmations_total` `unknown` / `ref_log_writes_blocked` | support | 2 (g1 i1): `gtest_cas_confirm_exact_ref.cpp`, `test_cas_gcs_relink_liveness` | merged |
| 32 | `CASRelinkConfirmRefusedLaneBroken` | `rename` | `CASRelinkConfirmationsUnknown` (7 merged into 1); family `cas_relink_confirmations_total` `unknown` / `ref_log_unavailable` | support | 2 (g1 i1): `gtest_cas_confirm_exact_ref.cpp`, `test_cas_gcs_relink_liveness` | merged |
| 33 | `CASRelinkConfirmRefusedStateLockBusy` | `rename` | `CASRelinkConfirmationsUnknown` (7 merged into 1); family `cas_relink_confirmations_total` `unknown` / `table_busy` | support | 3 (g2 i1): `gtest_cas_confirm_exact_ref.cpp`, `test_cas_gcs_relink_liveness`, `gtest_cas_part_folder_access.cpp` | merged |
| 34 | `CASRelinkConfirmRefusedMountCannotSpeak` | `rename` | `CASRelinkConfirmationsUnknown` (7 merged into 1); family `cas_relink_confirmations_total` `unknown` / `mount_not_ready` | support | 2 (g1 i1): `gtest_cas_confirm_exact_ref.cpp`, `test_cas_gcs_relink_liveness` | merged |
| 35 | `CASRelinkConfirmRefusedSlotMoved` | `rename` | `CASRelinkConfirmationsUnknown` (7 merged into 1); family `cas_relink_confirmations_total` `unknown` / `mount_lease_moved` | support | 2 (g1 i1): `gtest_cas_confirm_exact_ref.cpp`, `test_cas_gcs_relink_liveness` | merged |
| 36 | `CASRelinkConfirmRefusedSlotUnreadable` | `rename` | `CASRelinkConfirmationsUnknown` (7 merged into 1); family `cas_relink_confirmations_total` `unknown` / `mount_lease_unreadable` | support | 3 (g2 i1): `gtest_cas_confirm_exact_ref.cpp`, `test_cas_gcs_relink_liveness`, `gtest_cas_part_folder_access.cpp` | merged |
| 37 | `CASRefNeedsRecovery` | `rename` | `CASRefLogRecoveriesRequired` | operator | 9 (g1 s8): `gtest_cas_ref_install_safety.cpp`, `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s38_late_put_injection.py` | the ref log refuses writes until a replay from the store completes |
| 38 | `CASRefSweepDeferred` | `test-only` | gtest: sweep hook | support | 1 (g1): `gtest_cas_ref_writer.cpp` | sweep bookkeeping |
| 39 | `CASRefSweepRearmed` | `test-only` | gtest: sweep hook | support | 1 (g1): `gtest_cas_ref_writer.cpp` | retry variant (R2.3) |
| 40 | `CASRefStalePrecommitsReclaimed` | `cas_log` | `PrecommitRemove`, `reason_code` = `StaleWriter` | support | 1 (g1): `gtest_cas_ref_writer.cpp` |  |
| 41 | `CASRefRollbackBestEffortDropFailed` | `rename` | `CASRefRollbackRemovalsFailed` | support | 1 (g1): `gtest_cas_part_folder_access.cpp` | refs left live after a failed rollback delay GC; no log row exists |
| 42 | `CASRefTableEvictions` | `rename` | `CASRefTableCacheEvictions` | support | 0 | cache sizing signal: growth means repeated recovery reads |
| 43 | `CASRefGlobalListPages` | `delete` | duplicate of `ProfileEvents['CASRefListRequests']` on the `PlanFold` phase row | support | 4 (g1 s3): `gtest_cas_ref_gc.cpp`, `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s03_s05_scale.py` | a second count of requests the cell counts |
| 44 | `CASRefLogBodyGets` | `phase_metrics` | `ReadRefChanges` / `ref_log_reads_used` | support | 6 (g2 s4): `gtest_cas_gc_bounded_walk.cpp`, `ca-soak/scenarios/BACKLOG.md`, `gtest_cas_ref_gc.cpp` |  |
| 45 | `CASRefManifestBodyFoldGets` | `phase_metrics` | `ReadRefChanges` / `manifest_reads_used` | support | 6 (g1 s5): `gtest_cas_ref_gc.cpp`, `ca-soak/gc-ab/README.md`, `ca-soak/gc-ab/compare.py` |  |
| 46 | `CASRefEmittedEdges` | `phase_metrics` | `ReadRefChanges` / `blob_reference_changes_emitted` | support | 6 (g1 s5): `gtest_cas_ref_gc.cpp`, `ca-soak/gc-ab/compare.py`, `ca-soak/gc-ab/extract.py` |  |
| 47 | `CASRefCleanupObjectsDeleted` | `phase_metrics` | `DeleteFoldedRefObjects` / `ref_objects_deleted` | support | 5 (g1 s4): `gtest_cas_ref_gc.cpp`, `ca-soak/gc-ab/compare.py`, `ca-soak/gc-ab/extract.py` |  |
| 48 | `CASRefCleanupObjectsPlanned` | `phase_metrics` | `DeleteFoldedRefObjects` / `ref_objects_planned` | support | 1 (g1): `gtest_cas_ref_gc.cpp` |  |
| 49 | `CASRefCleanupNamespacesSkipped` | `phase_metrics` | `DeleteFoldedRefObjects` / `namespaces_skipped` | support | 1 (g1): `gtest_cas_ref_gc.cpp` |  |
| 50 | `CASRefCleanupStoppedLeaseMoved` | `phase_metrics` | `DeleteFoldedRefObjects` / `is_stopped_lease_lost` | support | 1 (g1): `gtest_cas_ref_gc.cpp` |  |
| 51 | `CASRefCleanupStoppedAuthorityUnverified` | `rename` | `CASRefCleanupAuthorityUnverified` | operator | 1 (g1): `gtest_cas_ref_gc.cpp` | R2.6: an alert while the round succeeds (`CAS/Gc/CasGc.cpp:5063-5067`) |
| 52 | `CASRefCleanupChunksUnderCatalogChange` | `phase_metrics` | `DeleteFoldedRefObjects` / `chunks_under_catalog_change` | support | 1 (g1): `gtest_cas_ref_gc.cpp` |  |
| 53 | `CASRefSnapshotPutBytes` | `rename` | `CASRefSnapshotsWrittenBytes` | support | 1 (g1): `gtest_cas_ref_writer.cpp` | snapshot write volume; name by R2.1 |
| 54 | `CASRefSnapshotTailLogs` | `test-only` | gtest: counting backend | support | 1 (g1): `gtest_cas_ref_writer.cpp` | snapshot mechanics |
| 55 | `CASRefSnapshotPublishDispatched` | `test-only` | gtest: counting backend counts snapshot `PUT`s; soak `s42`: `CASRefPutRequests` | support | 4 (g3 s1): `gtest_cas_ref_chunked_flush.cpp`, `ca-soak/scenarios/cards/s42_alloc_faults.py`, `gtest_cas_ref_snapshot_publish_ordering.cpp` | snapshot mechanics |
| 56 | `CASRefMaterializeInPlace` | `test-only` | no test reads it; a CPU profile shows the slow path | support | 0 | in-memory container mechanics |
| 57 | `CASRefMaterializeCopy` | `test-only` | no test reads it; a CPU profile shows the slow path | support | 0 | in-memory container mechanics |
| 58 | `CASRefSnapshotPublishBackoff` | `test-only` | gtest: publish hook; soak `s42`: `cas_requests_total{object="ref",outcome="unknown"}` | support | 3 (g2 s1): `gtest_cas_ref_snapshot_publish_ordering.cpp`, `ca-soak/scenarios/cards/s42_alloc_faults.py`, `gtest_cas_ref_writer.cpp` | retry mechanics |
| 59 | `CASRefCheckpointStamped` | `test-only` | gtest: counting backend | support | 1 (g1): `gtest_cas_ref_recovery_cas_walk.cpp` | one-time format step |
| 60 | `CASRefCheckpointPublished` | `test-only` | gtest: counting backend | support | 1 (g1): `gtest_cas_ref_recovery_cas_walk.cpp` | checkpoint mechanics |
| 61 | `CASRefCheckpointIdenticalSkip` | `test-only` | no test reads it | support | 0 | checkpoint mechanics |
| 62 | `CASRefCheckpointNotAdvanced` | `rename` | `CASRefCheckpointsNotAdvanced` | support | 1 (g1): `gtest_cas_ref_writer.cpp` | explains recoveries that replay from an old base and ref cleanup that trims nothing |
| 63 | `CASGCClampSuppressedPasses` | `rename` | `CASGCRoundsSuppressed` | operator | 2 (s2): `ca-soak/soak/evidence.py`, `ca-soak/soak/signals.py` | GC reclaims nothing while rounds are suppressed |
| 64 | `CASGCDeadPrecommitSkipped` | `phase_metrics` | `ReadRefChanges` / `dead_precommits_skipped`; row `DeadPrecommitSkip` in `cas_log` | support | 0 |  |
| 65 | `CASBlobGet` | `delete` | no cell: no server code reads a blob key through the CAS backend. Blob data is read by the object-storage disk (`S3GetObject`, `ReadBufferFromS3Bytes`) | support | 8 (g1 s7): `gtest_cas_observability.cpp`, `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s06_s08_manifest_parts.py` | counts only in `cas-inspect <blob key>` |
| 66 | `CASBlobGetStream` | `delete` | no cell: no server code reads a blob key through the CAS backend. Blob data is read by the object-storage disk (`S3GetObject`, `ReadBufferFromS3Bytes`) | support | 5 (s5): `ca-soak/scenarios/cards/s06_s08_manifest_parts.py`, `ca-soak/scenarios/cards/s19_s22_clone_fetch.py`, `ca-soak/scenarios/cards/s41_wide_insert_baseline.py` | counts only in `cas-inspect <blob key>` |
| 67 | `CASBlobDelete` | `rename` | `CASBlobDeleteRequests`; family `blob` / `delete`, `delete_batch` / `ok`, `miss`, `conflict` | operator | 11 (g1 s10): `gtest_cas_observability.cpp`, `ca-soak/scenarios/BACKLOG.md`, `ca-soak/scenarios/README.md` | the cell counts requests, not keys: a batch of 1000 keys adds 1, not 1000 |
| 68 | `CASBlobList` | `rename` | `CASBlobListRequests`; family `blob` / `list` / `ok` | support | 8 (g1 s7): `gtest_cas_observability.cpp`, `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s03_s05_scale.py` | one `LIST` page, as today |
| 69 | `CASBlobIntentGet` | `rename` | `CASIntentGetRequests`; family `intent` / `get` / `ok`, `miss` | support | 8 (g1 i2 q1 s4): `gtest_cas_observability.cpp`, `test_cas_blob_intent_migration`, `05486_cas_blob_intent_requests.sh` | the cell counts buffered and streamed reads, found or not |
| 70 | `CASBlobIntentPut` | `rename` | `CASIntentPutRequests`; family `intent` / `put` / `ok`, `exists` | support | 6 (g1 i1 s4): `gtest_cas_observability.cpp`, `test_cas_s3`, `ca-soak/gc-ab/t3.py` | the cell counts every write request sent, with or without a condition, whatever the answer |
| 71 | `CASBlobIntentDelete` | `rename` | `CASIntentDeleteRequests`; family `intent` / `delete_batch` / `ok` | support | 4 (g1 s3): `gtest_cas_observability.cpp`, `ca-soak/scenarios/cards/s41_wide_insert_baseline.py`, `ca-soak/scenarios/cards/s49_kill_insert_mid_upload.py` | the cell counts requests, not keys: a batch of 1000 keys adds 1, not 1000 |
| 72 | `CASBlobIntentList` | `rename` | `CASIntentListRequests`; family `intent` / `list` / `ok` | support | 5 (g1 s4): `gtest_cas_observability.cpp`, `ca-soak/scenarios/cards/s34_s35_d1_churn.py`, `ca-soak/scenarios/cards/s41_wide_insert_baseline.py` |  |
| 73 | `CASGCIntentCreated` | `phase_metrics` | `ReduceBlobReferences` / `intents_created` (new key) | support | 2 (g1 s1): `gtest_cas_observability.cpp`, `ca-soak/soak/evidence.py` |  |
| 74 | `CASGCIntentConfirmedExisting` | `phase_metrics` | `ReduceBlobReferences` / `intents_found_existing` (new key) | support | 4 (g3 s1): `gtest_cas_gc_intents.cpp`, `ca-soak/soak/evidence.py`, `gtest_cas_migrate_pool.cpp` |  |
| 75 | `CASGCIntentUnconfirmedCarry` | `phase_metrics` | `ReduceBlobReferences` / `intents_unconfirmed` (new key) | support | 6 (g2 s4): `gtest_cas_gc_intents.cpp`, `ca-soak/gc-ab/extract.py`, `gtest_cas_observability.cpp` |  |
| 76 | `CASGCIntentDeleted` | `phase_metrics` | `DeleteScheduledBlobs` / `intents_deleted` | support | 4 (g2 s2): `gtest_cas_gc_intents.cpp`, `ca-soak/scenarios/cards/s15_s18_shards_lifecycle.py`, `gtest_cas_observability.cpp` |  |
| 77 | `CASGCIntentLeftOnSpare` | `phase_metrics` | `ReduceBlobReferences` / `intents_retained_for_referenced_blobs` (new key) | support | 5 (g2 s3): `gtest_cas_gc_intents.cpp`, `ca-soak/scenarios/cards/s15_s18_shards_lifecycle.py`, `gtest_cas_observability.cpp` |  |
| 78 | `CASGCIntentDeletedOnSpare` | `cas_log` | `BlobIntentDelete`, `reason_code` = `BlobReferencedAgain` | support | 2 (g2): `gtest_cas_gc_intents.cpp`, `gtest_cas_observability.cpp` |  |
| 79 | `CASGCIntentAdopted` | `phase_metrics` | `ReduceBlobReferences` / `intents_adopted` | support | 2 (g1 s1): `gtest_cas_gc_intents.cpp`, `ca-soak/soak/evidence.py` |  |
| 80 | `CASGCIntentStandingAnomaly` | `rename` | `CASBlobsPresentAfterDelete` | operator | 2 (g1 s1): `gtest_cas_gc_intents.cpp`, `ca-soak/soak/evidence.py` | R2.6: an alert while the round succeeds (`CAS/Gc/CasBlobInDegree.cpp:809-813`) |
| 81 | `CASGCUndecodableBlobBody` | `rename` | `CASBlobsHeaderInvalid` | operator | 1 (g1): `gtest_cas_gc_intents.cpp` | a blob body shorter than the blob header of the pool; `cas_log` row `BlobHeaderInvalid` names it |
| 82 | `CASGCIntentTokenRejected` | `rename` | `CASBlobVersionsUnrecognized` | operator | 2 (g2): `gtest_cas_gc_intents.cpp`, `gtest_cas_observability.cpp` | R2.6: an alert while the round succeeds (`CasBlobInDegree.cpp:649`) |
| 83 | `CASBlobReuseIntentPresent` | `cas_log` | `BlobWrite`, `reason_code` = `IntentPresent` | support | 10 (g3 i1 q1 s5): `gtest_cas_blob_intent_writer.cpp`, `test_cas_blob_intent_migration`, `05486_cas_blob_intent_requests.sh` |  |
| 84 | `CASBlobReuseTokenRejected` | `cas_log` | `BlobWrite`, `reason_code` = `VersionUnrecognized` | support | 6 (g2 s4): `gtest_cas_blob_intent_writer.cpp`, `ca-soak/scenarios/cards/s41_wide_insert_baseline.py`, `gtest_cas_observability.cpp` | refusal variant (R2.3) |
| 85 | `CASRefRepoint` | `cas_log` | `RefRepoint` | support | 3 (g2 s1): `gtest_ca_transaction.cpp`, `ca-soak/scenarios/cards/s03_s05_scale.py`, `gtest_cas_repoint.cpp` |  |
| 86 | `CASRefMove` | `cas_log` | `RefMove` | support | 1 (g1): `gtest_cas_part_folder_access.cpp` |  |
| 87 | `CASOwnershipConflict` | `delete` | duplicate of the `CAS_OWNERSHIP_CONFLICT` row of `system.errors` | operator | 1 (g1): `gtest_cas_part_folder_access.cpp` | conflict variant (R2.3) |
| 88 | `CASManifestInlineEntriesSelectedForBlob` | `cas_log` | `ManifestWrite`: `inline_files`, `inline_payload_bytes`, `length(blob_hashes)` | support | 1 (q1): `05815_cas_text_index_rebuild_inline_budget.sh` |  |
| 89 | `CASManifestPut` | `rename` | `CASManifestPutRequests`; family `manifest` / `put` / `ok` | support | 9 (q1 s3 y5): `05485_cas_ref_append_requests.sh`, `ca-soak/scenarios/cards/s12_s14_faults.py`, `cas-yardstick/reference/2026-09-30-647dbf9dfe9/samples.tsv` | the cell counts every write request sent, with or without a condition, whatever the answer |
| 90 | `CASManifestPutDeduplicated` | `merge` | `CASManifestPutRequests`; family `manifest` / `put` / `exists` | support | 0 |  |
| 91 | `CASManifestOverwrite` | `merge` | `CASManifestPutRequests`; family `manifest` / `compare_and_swap` / `ok` | support | 0 |  |
| 92 | `CASManifestCompareSwap` | `delete` | never counts: no call site passes the operation (`CasInstrumentedBackend.h:50-52`) | support | 0 | dead cell of the request table |
| 93 | `CASManifestCompareSwapConflict` | `merge` | `CASManifestPutRequests`; family `manifest` / `compare_and_swap` / `conflict` | support | 0 |  |
| 94 | `CASManifestHead` | `rename` | `CASManifestHeadRequests`; family `manifest` / `head` / `ok` | support | 1 (s1): `ca-soak/scenarios/cards/s06_s08_manifest_parts.py` | the cell counts every `HEAD` sent, found or not |
| 95 | `CASManifestHeadMiss` | `merge` | `CASManifestHeadRequests`; family `manifest` / `head` / `miss` | support | 0 |  |
| 96 | `CASManifestGet` | `rename` | `CASManifestGetRequests`; family `manifest` / `get` / `ok`, `miss` | support | 7 (q1 s1 y5): `05485_cas_ref_append_requests.sh`, `ca-soak/scenarios/BACKLOG.md`, `cas-yardstick/reference/2026-09-30-647dbf9dfe9/samples.tsv` | the cell counts buffered and streamed reads, found or not |
| 97 | `CASManifestGetStream` | `merge` | `CASManifestGetRequests`; family `manifest` / `get` / `ok` | support | 1 (q1): `05485_cas_ref_append_requests.sh` |  |
| 98 | `CASManifestDelete` | `rename` | `CASManifestDeleteRequests`; family `manifest` / `delete`, `delete_batch` / `ok`, `miss`, `conflict` | support | 1 (g1): `gtest_cas_bulk_delete_backend.cpp` | the cell counts requests, not keys: a batch of 1000 keys adds 1, not 1000 |
| 99 | `CASManifestList` | `rename` | `CASManifestListRequests`; family `manifest` / `list` / `ok` | support | 0 | one `LIST` page, as today |
| 100 | `CASRootPut` | `rename` | `CASRefPutRequests`; family `ref` / `put` / `ok` | support | 9 (q2 s2 y5): `05396_cas_root_put_per_insert.sh`, `ca-soak/scenarios/cards/s06_s08_manifest_parts.py`, `cas-yardstick/reference/2026-09-30-647dbf9dfe9/samples.tsv` | the cell counts every write request sent, with or without a condition, whatever the answer |
| 101 | `CASRootPutDeduplicated` | `merge` | `CASRefPutRequests`; family `ref` / `put` / `exists` | support | 0 |  |
| 102 | `CASRootOverwrite` | `merge` | `CASRefPutRequests`; family `ref` / `compare_and_swap` / `ok` | support | 1 (q1): `05485_cas_ref_append_requests.sh` |  |
| 103 | `CASRootCompareSwap` | `delete` | never counts: no call site passes the operation (`CasInstrumentedBackend.h:50-52`) | support | 9 (s9): `ca-soak/scenarios/BACKLOG.md`, `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s06_s08_manifest_parts.py` | dead cell of the request table |
| 104 | `CASRootCompareSwapConflict` | `merge` | `CASRefPutRequests`; family `ref` / `compare_and_swap` / `conflict` | support | 7 (q1 s6): `05485_cas_ref_append_requests.sh`, `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s06_s08_manifest_parts.py` |  |
| 105 | `CASRootHead` | `rename` | `CASRefHeadRequests`; family `ref` / `head` / `ok` | support | 4 (s4): `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s12_s14_faults.py`, `ca-soak/scenarios/cards/s19_s22_clone_fetch.py` | the cell counts every `HEAD` sent, found or not |
| 106 | `CASRootHeadMiss` | `merge` | `CASRefHeadRequests`; family `ref` / `head` / `miss` | support | 0 |  |
| 107 | `CASRootGet` | `rename` | `CASRefGetRequests`; family `ref` / `get` / `ok`, `miss` | support | 20 (q1 s11 y8): `05485_cas_ref_append_requests.sh`, `ca-soak/scenarios/BACKLOG.md`, `cas-yardstick/reference/2026-09-30-647dbf9dfe9/samples.tsv` | the cell counts buffered and streamed reads, found or not |
| 108 | `CASRootGetStream` | `merge` | `CASRefGetRequests`; family `ref` / `get` / `ok` | support | 0 |  |
| 109 | `CASRootDelete` | `rename` | `CASRefDeleteRequests`; family `ref` / `delete`, `delete_batch` / `ok`, `miss`, `conflict` | support | 2 (g1 s1): `gtest_cas_bulk_delete_backend.cpp`, `ca-soak/scenarios/BACKLOG.md` | the cell counts requests, not keys: a batch of 1000 keys adds 1, not 1000 |
| 110 | `CASRootList` | `rename` | `CASRefListRequests`; family `ref` / `list` / `ok` | support | 7 (q1 s6): `05053_cas_part_file_probes_no_list.sh`, `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s12_s14_faults.py` | one `LIST` page, as today |
| 111 | `CASGCPut` | `rename` | `CASGCStatePutRequests`; family `gc_state` / `put` / `ok` | support | 4 (g1 s3): `gtest_cas_backend.cpp`, `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s03_s05_scale.py` | the cell counts every write request sent, with or without a condition, whatever the answer. Keys under `gc/server-roots/` go to `CASServerRootPutRequests` |
| 112 | `CASGCPutDeduplicated` | `merge` | `CASGCStatePutRequests`; family `gc_state` / `put` / `exists` | support | 0 | keys under `gc/server-roots/` go to `CASServerRootPutRequests` |
| 113 | `CASGCOverwrite` | `merge` | `CASGCStatePutRequests`; family `gc_state` / `compare_and_swap` / `ok` | support | 1 (s1): `ca-soak/gc-ab/t3.py` | keys under `gc/server-roots/` go to `CASServerRootPutRequests` |
| 114 | `CASGCCompareSwap` | `delete` | never counts: no call site passes the operation (`CasInstrumentedBackend.h:50-52`) | support | 1 (s1): `ca-soak/scenarios/README.md` | dead cell of the request table |
| 115 | `CASGCRetireReplaced` | `cas_log` | `BlobCondemn` with a non-empty `old_object_version` | support | 3 (g1 s2): `gtest_cas_observability.cpp`, `ca-soak/scenarios/BACKLOG.md`, `ca-soak/soak/evidence.py` |  |
| 116 | `CASGCCompareSwapConflict` | `merge` | `CASGCStatePutRequests`; family `gc_state` / `compare_and_swap` / `conflict` | support | 1 (s1): `ca-soak/scenarios/README.md` | keys under `gc/server-roots/` go to `CASServerRootPutRequests` |
| 117 | `CASGCHead` | `rename` | `CASGCStateHeadRequests`; family `gc_state` / `head` / `ok` | support | 3 (s3): `ca-soak/gc-ab/t3.py`, `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s23_s27_misc.py` | the cell counts every `HEAD` sent, found or not. Keys under `gc/server-roots/` go to `CASServerRootHeadRequests` |
| 118 | `CASGCHeadMiss` | `merge` | `CASGCStateHeadRequests`; family `gc_state` / `head` / `miss` | support | 0 | keys under `gc/server-roots/` go to `CASServerRootHeadRequests` |
| 119 | `CASGCGet` | `rename` | `CASGCStateGetRequests`; family `gc_state` / `get` / `ok`, `miss` | support | 8 (s8): `ca-soak/gc-ab/compare.py`, `ca-soak/gc-ab/t3.py`, `ca-soak/scenarios/BACKLOG.md` | the cell counts buffered and streamed reads, found or not. Keys under `gc/server-roots/` go to `CASServerRootGetRequests` |
| 120 | `CASGCGetStream` | `merge` | `CASGCStateGetRequests`; family `gc_state` / `get` / `ok` | support | 0 | keys under `gc/server-roots/` go to `CASServerRootGetRequests` |
| 121 | `CASGCDelete` | `rename` | `CASGCStateDeleteRequests`; family `gc_state` / `delete`, `delete_batch` / `ok`, `miss`, `conflict` | support | 9 (s9): `ca-soak/gc-ab/compare.py`, `ca-soak/gc-ab/extract.py`, `ca-soak/gc-ab/t3.py` | the cell counts requests, not keys: a batch of 1000 keys adds 1, not 1000 |
| 122 | `CASGCList` | `rename` | `CASGCStateListRequests`; family `gc_state` / `list` / `ok` | support | 6 (s6): `ca-soak/gc-ab/compare.py`, `ca-soak/gc-ab/extract.py`, `ca-soak/scenarios/README.md` | one `LIST` page, as today. Keys under `gc/server-roots/` go to `CASServerRootListRequests` |
| 123 | `CASGCReadAheadHit` | `phase_metrics` | `ReadRefChanges`, `ReduceBlobReferences` / `*_reads_used` minus `*_reads_awaited` | support | 7 (g3 s4): `gtest_cas_gc_intents.cpp`, `ca-soak/gc-ab/compare.py`, `gtest_cas_gc_key_reader.cpp` |  |
| 124 | `CASGCReadAheadMiss` | `phase_metrics` | `ReduceBlobReferences` / `candidate_heads_unhinted` | support | 5 (g1 s4): `gtest_cas_gc_key_reader.cpp`, `ca-soak/gc-ab/compare.py`, `ca-soak/gc-ab/extract.py` | miss variant (R2.3) |
| 125 | `CASGCReadAheadWasted` | `phase_metrics` | `ReadRefChanges`, `ReduceBlobReferences` / `*_reads_issued` minus `*_reads_used`, `*_heads_discarded` | support | 6 (g3 s3): `gtest_cas_gc_key_reader.cpp`, `ca-soak/gc-ab/compare.py`, `gtest_cas_orphan_sweep_requests.cpp` |  |
| 126 | `CASServerPut` | `delete` | never counts: `classifyCasNs` has no branch for the class. The new `CASServerRoot*Requests` cells count what this row was meant to | support | 0 | dead row of the request table |
| 127 | `CASServerPutDeduplicated` | `delete` | never counts: `classifyCasNs` has no branch for the class. The new `CASServerRoot*Requests` cells count what this row was meant to | support | 0 | dead row of the request table |
| 128 | `CASServerOverwrite` | `delete` | never counts: `classifyCasNs` has no branch for the class. The new `CASServerRoot*Requests` cells count what this row was meant to | support | 0 | dead row of the request table |
| 129 | `CASServerCompareSwap` | `delete` | never counts: `classifyCasNs` has no branch for the class. The new `CASServerRoot*Requests` cells count what this row was meant to | support | 0 | dead row of the request table |
| 130 | `CASServerCompareSwapConflict` | `delete` | never counts: `classifyCasNs` has no branch for the class. The new `CASServerRoot*Requests` cells count what this row was meant to | support | 0 | dead row of the request table |
| 131 | `CASServerHead` | `delete` | never counts: `classifyCasNs` has no branch for the class. The new `CASServerRoot*Requests` cells count what this row was meant to | support | 0 | dead row of the request table |
| 132 | `CASServerHeadMiss` | `delete` | never counts: `classifyCasNs` has no branch for the class. The new `CASServerRoot*Requests` cells count what this row was meant to | support | 0 | dead row of the request table |
| 133 | `CASServerGet` | `delete` | never counts: `classifyCasNs` has no branch for the class. The new `CASServerRoot*Requests` cells count what this row was meant to | support | 0 | dead row of the request table |
| 134 | `CASServerGetStream` | `delete` | never counts: `classifyCasNs` has no branch for the class. The new `CASServerRoot*Requests` cells count what this row was meant to | support | 0 | dead row of the request table |
| 135 | `CASServerDelete` | `delete` | never counts: `classifyCasNs` has no branch for the class. The new `CASServerRoot*Requests` cells count what this row was meant to | support | 0 | dead row of the request table |
| 136 | `CASServerList` | `delete` | never counts: `classifyCasNs` has no branch for the class. The new `CASServerRoot*Requests` cells count what this row was meant to | support | 0 | dead row of the request table |
| 137 | `CASOtherPut` | `rename` | `CASOtherPutRequests`; family `other` / `put` / `ok` | support | 0 | the cell counts every write request sent, with or without a condition, whatever the answer |
| 138 | `CASOtherPutDeduplicated` | `merge` | `CASOtherPutRequests`; family `other` / `put` / `exists` | support | 1 (g1): `gtest_cas_observability.cpp` |  |
| 139 | `CASOtherOverwrite` | `merge` | `CASOtherPutRequests`; family `other` / `compare_and_swap` / `ok` | support | 0 | today also counts `blob-intents/` keys (`CasInstrumentedBackend.cpp:122-124`); those go to `CASIntentPutRequests` |
| 140 | `CASOtherCompareSwap` | `delete` | never counts: no call site passes the operation (`CasInstrumentedBackend.h:50-52`) | support | 0 | dead cell of the request table |
| 141 | `CASOtherCompareSwapConflict` | `merge` | `CASOtherPutRequests`; family `other` / `compare_and_swap` / `conflict` | support | 1 (s1): `ca-soak/scenarios/cards/s53_ddl_storm_shared_catalog.py` | today also counts `blob-intents/` keys (`CasInstrumentedBackend.cpp:122-124`); those go to `CASIntentPutRequests` |
| 142 | `CASOtherHead` | `rename` | `CASOtherHeadRequests`; family `other` / `head` / `ok` | support | 0 | the cell counts every `HEAD` sent, found or not. Today also counts `blob-intents/` keys (`CasInstrumentedBackend.cpp:122-124`); those go to `CASIntentHeadRequests` |
| 143 | `CASOtherHeadMiss` | `merge` | `CASOtherHeadRequests`; family `other` / `head` / `miss` | support | 1 (g1): `gtest_cas_backend.cpp` | today also counts `blob-intents/` keys (`CasInstrumentedBackend.cpp:122-124`); those go to `CASIntentHeadRequests` |
| 144 | `CASOtherGet` | `rename` | `CASOtherGetRequests`; family `other` / `get` / `ok`, `miss` | support | 7 (q1 s1 y5): `05485_cas_ref_append_requests.sh`, `ca-soak/gc-ab/t3.py`, `cas-yardstick/reference/2026-09-30-647dbf9dfe9/samples.tsv` | the cell counts buffered and streamed reads, found or not |
| 145 | `CASOtherGetStream` | `merge` | `CASOtherGetRequests`; family `other` / `get` / `ok` | support | 0 | today also counts `blob-intents/` keys (`CasInstrumentedBackend.cpp:122-124`); those go to `CASIntentGetRequests` |
| 146 | `CASOtherDelete` | `rename` | `CASOtherDeleteRequests`; family `other` / `delete`, `delete_batch` / `ok`, `miss`, `conflict` | support | 0 | the cell counts requests, not keys: a batch of 1000 keys adds 1, not 1000 |
| 147 | `CASOtherList` | `rename` | `CASOtherListRequests`; family `other` / `list` / `ok` | support | 0 | one `LIST` page, as today |
| 148 | `CASGCRetiredCondemned` | `rename` | `CASBlobsCondemned` | operator | 3 (g1 s2): `gtest_cas_observability.cpp`, `ca-soak/gc-ab/extract.py`, `ca-soak/scenarios/BACKLOG.md` | garbage found; with `CASBlobsDeleted` gives GC headroom |
| 149 | `CASGCRetiredSpared` | `phase_metrics` | column `blobs_spared` of the `RoundFinish` row; `cas_log` row `BlobSpare` | support | 1 (g1): `gtest_cas_gc_round.cpp` |  |
| 150 | `CASGCRetiredSparedByReref` | `cas_log` | `BlobSpare` | support | 2 (s2): `ca-soak/scenarios/cards/s38_late_put_injection.py`, `ca-soak/soak/evidence.py` |  |
| 151 | `CASGCRetiredIntentConfirmed` | `phase_metrics` | column `blobs_scheduled_for_deletion` of the `RoundFinish` row; `cas_log` row `BlobDeleteSchedule` | support | 3 (g1 s2): `gtest_cas_gc_intents.cpp`, `ca-soak/gc-ab/extract.py`, `ca-soak/soak/evidence.py` |  |
| 152 | `CASGCRetiredBodyDeleted` | `rename` | `CASBlobsDeleted` | operator | 3 (g1 s2): `gtest_cas_gc_intents.cpp`, `ca-soak/gc-ab/extract.py`, `ca-soak/soak/evidence.py` | narrowed: bodies confirmed absent after the delete (removed or already absent). Today it also counts a replaced body (`CAS/Gc/CasGc.cpp:715-716`) |
| 153 | `CASGCRetiredBodyDeleteFailed` | `rename` | `CASBlobDeletesFailed` | operator | 3 (g2 s1): `gtest_cas_gc_intents.cpp`, `ca-soak/soak/evidence.py`, `gtest_cas_gc_redelete_concurrency.cpp` | fails the round; store errors on delete |
| 154 | `CASGCRetiredGraduated` | `delete` | alias of `CASGCRetiredIntentConfirmed` | support | 1 (g1): `gtest_cas_gc_intents.cpp` |  |
| 155 | `CASGCRetiredRedeleted` | `delete` | alias of `CASGCRetiredBodyDeleted` | support | 1 (g1): `gtest_cas_gc_intents.cpp` |  |
| 156 | `CASGCRetiredRedeleteFailed` | `delete` | alias of `CASGCRetiredBodyDeleteFailed` | support | 1 (g1): `gtest_cas_gc_intents.cpp` |  |
| 157 | `CASGCUnmatchedRemoveDeltas` | `rename` | `CASBlobReferenceRemovalsUnmatched` | operator | 4 (s4): `ca-soak/scenarios/README.md`, `ca-soak/scenarios/cards/s42_alloc_faults.py`, `ca-soak/soak/run.py` | R2.6: an alert while the round succeeds (`CasBlobInDegree.cpp:973`) |
| 158 | `CASGCHeartbeatFenceOuts` | `rename` | `CASMountsFencedByGC` | operator | 0 | the leader fenced a dead mount; the fenced server shows `CASMountLeasesLost` |
| 159 | `CASBlobPublishDigestMismatch` | `rename` | `CASBlobUploadDigestMismatches` | operator | 3 (g1 s2): `gtest_cas_blob_publish_digest.cpp`, `ca-soak/scenarios/cards/s49_kill_insert_mid_upload.py`, `ca-soak/scenarios/cards/s50_timeout_insert_mid_upload.py` | integrity failure of a source file |
| 160 | `CASGCEnumerationPages` | `delete` | duplicate of `ProfileEvents['CASManifestListRequests']`, `['CASGCStateListRequests']` and `['CASRefListRequests']` on the phase rows that list (`CAS/Gc/CasOrphanManifestSweep.cpp:740`, `CAS/Gc/CasGc.cpp:5120`, `:5412`) | support | 1 (g1): `gtest_cas_gc_round.cpp` | a second count of requests the cells count |
| 161 | `CASBulkDeleteRequests` | `merge` | the `Delete` cell of the batch (`CASManifestDeleteRequests`, `CASRefDeleteRequests`, `CASIntentDeleteRequests`, `CASGCStateDeleteRequests`); family that `object` / `delete_batch` / `ok` | support | 6 (g2 i1 s3): `gtest_cas_bulk_delete_backend.cpp`, `test_cas_gc_bulk_delete`, `ca-soak/gc-ab/compare.py` | a batch counts once in its cell |
| 162 | `CASGCRefWalkPlansBuilt` | `delete` | duplicate of the count of `PlanFold` phase rows | support | 3 (g3): `gtest_cas_gc_frontier_gate.cpp`, `gtest_cas_gc_rebuild.cpp`, `gtest_cas_gc_round_defer.cpp` | constant 1 per round |
| 163 | `CASGCUnmatchedAdoptedParentLives` | `phase_metrics` | `PlanFold` / `parent_namespaces_dropped` | support | 2 (g2): `gtest_cas_gc_frontier_gate.cpp`, `gtest_cas_ref_catalog.cpp` |  |
| 164 | `CASGCStuckRemovals` | `phase_metrics` | `PlanFold` / `namespaces_stuck_removing` (new key); asynchronous metric `CASNamespacesStuckRemoving` | operator | 2 (g2): `gtest_cas_ref_catalog.cpp`, `gtest_cas_ref_writer.cpp` | a state re-counted every round, not an event (R1). Removed in step 7, with the metric that replaces its alert |
| 165 | `CASGCStalledCreatingCancelled` | `phase_metrics` | `ReconcileNamespaceCatalog` / `namespace_creations_cancelled` | support | 1 (g1): `gtest_cas_gc_frontier_gate.cpp` |  |
| 166 | `CASOwnCreatingCancelled` | `test-only` | gtest: catalog hook; the `Information` log line stays | support | 2 (g2): `gtest_cas_gc_frontier_gate.cpp`, `gtest_cas_own_creating_cleanup.cpp` |  |
| 167 | `CASGCNamespaceCleanupLeaks` | `rename` | `CASNamespaceObjectsLeaked` | operator | 1 (g1): `gtest_cas_gc_frontier_gate.cpp` | objects GC could not delete: a space leak with no other counter |
| 168 | `CASDetachedWorkDrainTimeouts` | `rename` | `CASTeardownDrainTimeouts` | support | 1 (g1): `gtest_cas_detached_work.cpp` | a teardown left background work running; nothing else records it |
| 169 | `CASEventDroppedContextExpired` | `rename` | `CASLogRowsDropped` | support | 1 (g1): `gtest_cas_shutdown_context.cpp` | explains missing `cas_log` / `cas_gc_log` rows |
| 170 | `CASGCUnappliedFoldedTransactions` | `phase_metrics` | `ReduceBlobReferences` / `ref_transactions_unapplied`; the round ends `Failed` with `CORRUPTED_DATA` | support | 5 (s5): `ca-soak/scenarios/BACKLOG.md`, `ca-soak/scenarios/RUN_HISTORY.md`, `ca-soak/scenarios/cards/s38_late_put_injection.py` |  |
| 171 | `CASGCRebuildVirginByEnumeration` | `cas_log` | `GCStateRebuild`, `counters['is_baseline_absent']` = 1 | support | 1 (g1): `gtest_cas_gc_hold_grammar.cpp` |  |
| 172 | `CASPartFolderViewHits` | `rename` | `CASPartFolderCacheHits` | support | 1 (s1): `ca-soak/scenarios/cards/s06_s08_manifest_parts.py` | name follows `CASPartFolderCacheBytes` |
| 173 | `CASPartFolderViewValidationMismatches` | `test-only` | no test reads it | support | 0 | cache mechanics |
| 174 | `CASPartFolderViewMisses` | `rename` | `CASPartFolderCacheMisses` | support | 1 (s1): `ca-soak/scenarios/BACKLOG.md` | R2.3: a miss costs a manifest read; upstream caches pair `Hits` with `Misses` |
| 175 | `CASPartFolderViewOversizedBypasses` | `test-only` | no test reads it | support | 0 | cache mechanics |
| 176 | `CASPartFolderViewInvalidations` | `test-only` | no test reads it | support | 0 | cache mechanics |
| 177 | `CASPartFolderManifestGets` | `delete` | a second count of requests `CASManifestGetRequests` counts; per query the cell gives the number (inference: other manifest reads of a `SELECT` were not enumerated) | support | 0 |  |
| 178 | `CASConditionalWriteAttempts` | `delete` | duplicate of the sum of the `Put` cells | support | 2 (s2): `ca-soak/scenarios/cards/s06_s08_manifest_parts.py`, `ca-soak/scenarios/cards/s53_ddl_storm_shared_catalog.py` |  |
| 179 | `CASConditionalWriteCommitted` | `delete` | duplicate of the `ok`, `exists` and `conflict` rows of `put` and `compare_and_swap` in the family | support | 2 (s2): `ca-soak/scenarios/cards/s06_s08_manifest_parts.py`, `ca-soak/scenarios/cards/s53_ddl_storm_shared_catalog.py` |  |
| 180 | `CASConditionalWriteDefiniteFailure` | `family` | any `object` / `put`, `compare_and_swap` / `refused` | support | 0 |  |
| 181 | `CASConditionalWriteUnresolved` | `family` | any `object` / `put`, `compare_and_swap` / `unknown` | support | 2 (g1 s1): `gtest_cas_s3_single_attempt_client.cpp`, `ca-soak/scenarios/cards/s53_ddl_storm_shared_catalog.py` |  |
| 182 | `CASRequestAttempt` | `delete` | duplicate of the sum of the `Put` cells | support | 5 (y5): `cas-yardstick/reference/2026-09-30-647dbf9dfe9/samples.tsv`, `cas-yardstick/reference/2026-09-30-647dbf9dfe9/summary.tsv`, `cas-yardstick/reference/2026-12-03-8a212b543b62/samples.tsv` |  |
| 183 | `CASRequestReissue` | `rename` | `CASRequestsRetried` | support | 3 (g3): `gtest_cas_bulk_delete_engine.cpp`, `gtest_cas_ref_catalog.cpp`, `gtest_cas_requests.cpp` | R2.3: the only retry count (the S3 client makes one attempt); the family has no label for it |
| 184 | `CASRequestConflictPause` | `family` | any `object` / `compare_and_swap` / `conflict` | support | 4 (g3 s1): `gtest_cas_pool.cpp`, `ca-soak/scenarios/cards/s53_ddl_storm_shared_catalog.py`, `gtest_cas_ref_catalog.cpp` | loses: pauses taken as opposed to races lost |
| 185 | `CASRequestResolveRead` | `rename` | `CASWriteResolutionReads` | support | 3 (g2 i1): `gtest_cas_pool.cpp`, `test_cas_gcs`, `gtest_cas_throttling_gate.cpp` | counted before the read is sent, so it counts reads issued, not writes resolved (`CAS/Backend/CasRequests.cpp:1149`) |
| 186 | `CASRequestGaveUp` | `rename` | `CASWritesGivenUp` | operator | 1 (g1): `gtest_cas_hot_keys.cpp` | a write ended with an unknown outcome |
| 187 | `CASRequestRefused` | `family` | any `object` / `put`, `compare_and_swap` / `refused` | support | 0 |  |
| 188 | `CASRequestFenceLostPostWrite` | `rename` | `CASWritesFencedAfterCommit` | support | 1 (g1): `gtest_cas_ref_writer.cpp` | a write landed but was not acknowledged: explains orphan objects after a lease loss |
| 189 | `CASRequestConnectFailureHint` | `rename` | `CASConnectFailures` | support | 1 (g1): `gtest_cas_requests.cpp` | the server cannot open connections to the store |
| 190 | `CASRequestFirstAttemptFuse` | `test-only` | gtest: counting backend; the resend it causes is in `CASRequestsRetried` | support | 1 (g1): `gtest_cas_requests.cpp` | retry variant (R2.3) |
| 191 | `CASMountRenewalAttempts` | `merge` | `CASServerRootPutRequests`; family `server_root` / `compare_and_swap` / every outcome | support | 4 (g2 i1 s1): `gtest_cas_mount_renewal_progress.cpp`, `test_cas_mount_renewal_retry`, `ca-soak/scenarios/cards/s39_lease_fault_tolerance.py` | the cell also counts the other writes under `gc/server-roots/`: claim, release, owner, epoch. A renewal that needed more than one attempt writes a `MountLeaseRenew` row with `attempts` |
| 192 | `CASMountRenewalRetries` | `cas_log` | `MountLeaseRenew`: column `attempts` | support | 3 (g1 i1 s1): `gtest_cas_observability.cpp`, `test_cas_mount_renewal_retry`, `ca-soak/scenarios/cards/s39_lease_fault_tolerance.py` | retry variant (R2.3) |
| 193 | `CASMountRenewalResolved` | `cas_log` | `MountLeaseRenew`, `reason_code` = `CommittedByRead` | support | 3 (g1 i1 s1): `gtest_cas_observability.cpp`, `test_cas_mount_renewal_retry`, `ca-soak/scenarios/cards/s39_lease_fault_tolerance.py` |  |
| 194 | `CASMountRenewalRecovered` | `cas_log` | `MountLeaseRenew`, `status` = `Ok` | support | 3 (g1 i1 s1): `gtest_cas_observability.cpp`, `test_cas_mount_renewal_retry`, `ca-soak/scenarios/cards/s39_lease_fault_tolerance.py` |  |
| 195 | `CASMountRenewalDeadlineExceeded` | `cas_log` | `MountLeaseRenew`, `status` = `Failed`, `reason_code` = `LeaseDeadlineExceeded` | operator | 2 (g1 s1): `gtest_cas_observability.cpp`, `ca-soak/scenarios/cards/s39_lease_fault_tolerance.py` |  |
| 196 | `CASMountLeaseLost` | `rename` | `CASMountLeasesLost` | operator | 4 (g2 i1 s1): `gtest_cas_mount.cpp`, `test_cas_mount_renewal_retry`, `ca-soak/scenarios/cards/s39_lease_fault_tolerance.py` | writes pause until the remount |
| 197 | `CASRemountAttempts` | `cas_log` | `MountRemount` (count of rows) | support | 4 (g1 i2 s1): `gtest_cas_pool.cpp`, `test_cas_mount_renewal_retry`, `ca-soak/scenarios/cards/s39_lease_fault_tolerance.py` |  |
| 198 | `CASRemountSucceeded` | `cas_log` | `MountRemount`, `status` = `Ok` | support | 3 (g1 i1 s1): `gtest_cas_pool.cpp`, `test_cas_mount_renewal_retry`, `ca-soak/scenarios/cards/s39_lease_fault_tolerance.py` |  |
| 199 | `CASRemountFailed` | `rename` | `CASMountRemountsFailed` | operator | 4 (g2 i1 s1): `gtest_cas_decommission.cpp`, `test_cas_mount_renewal_retry`, `ca-soak/scenarios/cards/s39_lease_fault_tolerance.py` | the disk stays not live while this grows |
| 200 | `CASMountReleaseSkippedForeignOccupant` | `cas_log` | `MountLeaseRenew`, `status` = `Conflict`, `reason_code` = `ForeignWriter` | support | 2 (g2): `gtest_cas_pool.cpp`, `gtest_cas_ref_contiguous_alloc.cpp` |  |
| 201 | `CASMountExclusivityViolation` | `rename` | `CASMountExclusivityViolations` | operator | 4 (g4): `gtest_cas_gc_round.cpp`, `gtest_cas_mount.cpp`, `gtest_cas_pool.cpp` | must stay 0 |
| 202 | `CASRemountHeldTransient` | `cas_log` | `MountRemount`, `status` = `Failed`, `reason` = pool identity not decided | support | 0 |  |
| 203 | `CASIdentityLost` | `rename` | `CASDisksIdentityLost` | operator | 2 (g2): `gtest_cas_mount.cpp`, `gtest_cas_pool.cpp` | terminal: restart or `SYSTEM CAS FORGET`. Counts disk transitions, hence `Disks` |
| 204 | `CASDataRootVanished` | `rename` | `CASDisksVanished` | operator | 0 | terminal: the disk is gone until restart |
| 205 | `CASRefRecoveryEpochSealed` | `test-only` | gtest: counting backend; soak `s38`: `cas-inspect` of the tombstone key (inference) | support | 7 (g3 s4): `gtest_cas_pool.cpp`, `ca-soak/scenarios/cards/s38_late_put_injection.py`, `gtest_cas_ref_recovery_cas_walk.cpp` | recovery walk internals |
| 206 | `CASRefRecoveryEpochSealAdopted` | `test-only` | gtest: counting backend | support | 1 (g1): `gtest_cas_ref_recovery_cas_walk.cpp` | recovery walk internals |
| 207 | `CASRefRecoveryStragglerAdopted` | `test-only` | gtest: counting backend; soak signals: no replacement | support | 3 (g1 s2): `gtest_cas_ref_recovery_cas_walk.cpp`, `ca-soak/soak/signals.py`, `ca-soak/tests/test_signals.py` | recovery walk internals |
| 208 | `CASRefRecoveryCancelled` | `test-only` | gtest: recovery hook | support | 1 (g1): `gtest_cas_ref_recovery_cas_walk.cpp` | recovery walk internals |
| 209 | `CASRefRecoveryStreamHole` | `rename` | `CASRefLogStreamHoles` | operator | 7 (s7): `ca-soak/scenarios/BACKLOG.md`, `ca-soak/scenarios/RUN_HISTORY.md`, `ca-soak/scenarios/cards/s38_late_put_injection.py` | possible loss of a ref-log record |
| 210 | `CASBlobAdoptTrusted` | `cas_log` | `BlobReuse`, `reason_code` = `TrustedByManifest` | support | 3 (g1 s2): `gtest_cas_part_write.cpp`, `ca-soak/scenarios/cards/s49_kill_insert_mid_upload.py`, `ca-soak/scenarios/cards/s50_timeout_insert_mid_upload.py` | counted in `CASBlobsReused` |
| 211 | `CASRetryLater` | `rename` | `CASRetryLaterErrors` | operator | 3 (g3): `gtest_cas_part_write.cpp`, `gtest_cas_ref_writer.cpp`, `gtest_cas_requests.cpp` | callers are told to retry later |
| 212 | `CASRefCatalogConflictPause` | `family` | `other` / `compare_and_swap` / `conflict` | support | 1 (g1): `gtest_cas_ref_catalog.cpp` | loses: pauses taken as opposed to races lost |
| 213 | `CASRefCatalogFaultPause` | `family` | `other` / `compare_and_swap` / `unknown` | support | 1 (g1): `gtest_cas_ref_catalog.cpp` | loses: pauses taken as opposed to faults settled |
| 214 | `CASManifestDecodeCacheHits` | `keep` |  | support | 1 (g1): `gtest_cas_pool.cpp` |  |
| 215 | `CASManifestDecodeCacheMisses` | `keep` |  | support | 1 (g1): `gtest_cas_pool.cpp` | R2.3: upstream caches pair `Hits` with `Misses` |
| 216 | `CASManifestDecodeCacheEvictions` | `keep` |  | support | 1 (g1): `gtest_cas_pool.cpp` | cache sizing signal |

### Events that remain in `system.events` {#a-final-list}

88 events. Every description states the counting boundary (R2.4): attempts or completed work, whether a retry counts again, distinct objects or references, and what a failed operation or GC round contributes. "Completed" means the event is counted after the store confirmed the work.

**Requests (33 cells)**

All 33 share one boundary, stated in [Request cells](#a-cells): one per backend call, counted when the call returns or throws; a resend counts again; a failed query or GC round contributes every call it made. The registered description of each cell repeats it:

| Event | Description |
|---|---|
| `CASBlobPutRequests` | Number of write requests for blob keys (`blobs/`). A write with a condition (create if absent, replace this version) counts like any other. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. One per publication attempt of a blob body. |
| `CASBlobHeadRequests` | Number of `HEAD` requests for blob keys (`blobs/`). Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASBlobDeleteRequests` | Number of delete requests for blob keys (`blobs/`). A batch of up to 1000 keys is one request. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASBlobListRequests` | Number of `LIST` requests for blob keys (`blobs/`). One per page. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. In a server only `SYSTEM CAS FSCK` lists blobs. |
| `CASManifestPutRequests` | Number of write requests for part manifests (`cas/manifests/`). A write with a condition (create if absent, replace this version) counts like any other. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASManifestHeadRequests` | Number of `HEAD` requests for part manifests (`cas/manifests/`). Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASManifestGetRequests` | Number of read requests for part manifests (`cas/manifests/`). Buffered and streamed reads count alike. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASManifestDeleteRequests` | Number of delete requests for part manifests (`cas/manifests/`). A batch of up to 1000 keys is one request. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASManifestListRequests` | Number of `LIST` requests for part manifests (`cas/manifests/`). One per page. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASRefPutRequests` | Number of write requests for ref objects (`cas/ns/`, `roots/`). A write with a condition (create if absent, replace this version) counts like any other. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASRefHeadRequests` | Number of `HEAD` requests for ref objects (`cas/ns/`, `roots/`). Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASRefGetRequests` | Number of read requests for ref objects (`cas/ns/`, `roots/`). Buffered and streamed reads count alike. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASRefDeleteRequests` | Number of delete requests for ref objects (`cas/ns/`, `roots/`). A batch of up to 1000 keys is one request. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASRefListRequests` | Number of `LIST` requests for ref objects (`cas/ns/`, `roots/`). One per page. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASIntentPutRequests` | Number of write requests for deletion intents (`blob-intents/`). A write with a condition (create if absent, replace this version) counts like any other. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASIntentHeadRequests` | Number of `HEAD` requests for deletion intents (`blob-intents/`). Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. Counts only in the cleanup of a failed mount probe. |
| `CASIntentGetRequests` | Number of read requests for deletion intents (`blob-intents/`). Buffered and streamed reads count alike. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASIntentDeleteRequests` | Number of delete requests for deletion intents (`blob-intents/`). A batch of up to 1000 keys is one request. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASIntentListRequests` | Number of `LIST` requests for deletion intents (`blob-intents/`). One per page. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASServerRootPutRequests` | Number of write requests for server roots (`gc/server-roots/`): owner, epoch and mount slot. A write with a condition (create if absent, replace this version) counts like any other. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. Mostly renewals of the mount lease, on every server. |
| `CASServerRootHeadRequests` | Number of `HEAD` requests for server roots (`gc/server-roots/`): owner, epoch and mount slot. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASServerRootGetRequests` | Number of read requests for server roots (`gc/server-roots/`): owner, epoch and mount slot. Buffered and streamed reads count alike. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASServerRootListRequests` | Number of `LIST` requests for server roots (`gc/server-roots/`): owner, epoch and mount slot. One per page. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASGCStatePutRequests` | Number of write requests for GC state (`gc/` without `gc/server-roots/`). A write with a condition (create if absent, replace this version) counts like any other. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASGCStateHeadRequests` | Number of `HEAD` requests for GC state (`gc/` without `gc/server-roots/`). Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASGCStateGetRequests` | Number of read requests for GC state (`gc/` without `gc/server-roots/`). Buffered and streamed reads count alike. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASGCStateDeleteRequests` | Number of delete requests for GC state (`gc/` without `gc/server-roots/`). A batch of up to 1000 keys is one request. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASGCStateListRequests` | Number of `LIST` requests for GC state (`gc/` without `gc/server-roots/`). One per page. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASOtherPutRequests` | Number of write requests for the namespace catalog, the pool metadata, probes and staged uploads. A write with a condition (create if absent, replace this version) counts like any other. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASOtherHeadRequests` | Number of `HEAD` requests for the namespace catalog, the pool metadata, probes and staged uploads. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASOtherGetRequests` | Number of read requests for the namespace catalog, the pool metadata, probes and staged uploads. Buffered and streamed reads count alike. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |
| `CASOtherDeleteRequests` | Number of delete requests for the namespace catalog, the pool metadata, probes and staged uploads. A batch of up to 1000 keys is one request. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. Also a batch whose keys are of more than one object. |
| `CASOtherListRequests` | Number of `LIST` requests for the namespace catalog, the pool metadata, probes and staged uploads. One per page. Counts every request sent to the store, whatever the answer, also one that fails; a resend counts again. |

**Part writes (12)**

| Event | Description |
|---|---|
| `CASBlobsWritten` | Number of blob bodies published: a new version of the object now exists. Covers an upload to an absent key, an upload over a body that has a deletion intent, and a server-side copy. Completed publications only; a publication sent twice counts once; a body published by a write that later failed still counts. One `BlobWrite` row of `system.cas_log` each. New. |
| `CASBlobsWrittenBytes` | Payload bytes of the bodies counted by `CASBlobsWritten`, without the blob header. Same boundary. New. |
| `CASBlobsReused` | Number of times a part write needed a blob and found its body present, so nothing was uploaded. Counted per part write, not per distinct blob: two parts that reuse one blob count 2. Completed decisions only. One `BlobReuse` row each. |
| `CASBlobsReusedBytes` | Payload bytes of the blobs counted by `CASBlobsReused`. Every counted reuse adds its size: from the source file, or from the manifest entry when the blob is trusted through a published manifest. New. |
| `CASManifestsWritten` | Number of part manifests published. Completed writes only; a manifest of a part write that later failed still counts, and GC removes it. One `ManifestWrite` row each. New. |
| `CASInlineFilesWrittenBytes` | Payload bytes of files stored inside the manifests counted by `CASManifestsWritten`. Same boundary. New. |
| `CASBlobUploadsRetried` | Number of blob uploads sent again after an ambiguous or retryable failure. Counts resends, not failures: the last failed attempt of an upload that gives up is not counted here. The part write goes on. |
| `CASBlobUploadsFailed` | Number of blob uploads that ended with an exception after their attempts ran out. One per blob, not per attempt. The `INSERT` or merge fails. |
| `CASBlobUploadDigestMismatches` | Number of uploads refused because the bytes sent did not hash to the key of the blob. One per refused upload. Any growth means a source file changed or is damaged. |
| `CASWritesGivenUp` | Number of writes to the store that ended without a proven outcome: at a deadline, on a lost mount lease, or unresolved. One per write, after its attempts. The caller gets a retry-later error. |
| `CASWritesFencedAfterCommit` | Number of writes proven durable after the server lost its mount lease, and so not acknowledged. One per write. They can leave objects that only GC removes. |
| `CASRetryLaterErrors` | Number of `NETWORK_ERROR` exceptions ending in "retrying later" that the CAS layer raised. One error shared by several waiting callers counts once. |

**Request engine (4)**

| Event | Description |
|---|---|
| `CASRequestsRetried` | Number of write requests sent again after a failed or unanswered attempt. Counts resends only; the first attempt is in the `Put` cells. Growth means the store throttles, fails or is contended. |
| `CASWriteResolutionReads` | Number of reads (`GET` or `HEAD`) issued to learn the outcome of a refused or ambiguous write. Counted when the read is issued, whether or not it settles the write. The same reads also count in their `Get` or `Head` cell. |
| `CASConnectFailures` | Number of write attempts whose error named a failed connection: no free local port, refused or unreachable peer, connect timeout. One per attempt. |
| `CASNamespaceCatalogQueueWaitMicroseconds` | Total time writers of the namespace catalog waited for their turn on this server, in microseconds. Added when the wait ends, also when the write then fails. |

**References (14)**

| Event | Description |
|---|---|
| `CASRefLogRecordsWritten` | Number of records appended to ref logs. One record commits one batch of ref changes of a table. Completed appends only; an append with an unknown outcome is not counted until it is proven. |
| `CASRefMutationsWritten` | Number of ref changes (add, drop, move, repoint) committed in the records counted by `CASRefLogRecordsWritten`. Divide the two for the batch size. |
| `CASRefQueueWaitMicroseconds` | Total time ref changes waited in the queue of their table before a record carried them, in microseconds. Added per change when its wait ends, also when the append fails. |
| `CASRefSnapshotsWrittenBytes` | Bytes of ref-table snapshots written, as stored. Completed writes only. |
| `CASRefLogWritesBlocked` | Number of times the ref log of a table stopped accepting writes because an append ended with an unknown outcome and its retries ran out. One per transition. The current count is the asynchronous metric `CASNamespacesRefLogBlocked`. |
| `CASRefLogWritesResumed` | Number of blocked ref logs that resumed after the uncertain append was found durable. One per transition. |
| `CASRefLogRecoveriesRequired` | Number of times a ref log was closed for writes until a replay from the store completes. One per transition. |
| `CASRefLogConflictingObjectsUnreadable` | Number of appends that met another object at their position and could not read it. One per append attempt. Sustained growth can hide a second writer on the same mount. |
| `CASRefLogStreamHoles` | Number of times a recovery found a missing ref-log record below a durable one. One per recovery that sees the hole, so the same hole counts again at the next recovery. An increase means a newly observed hole or a repeated recovery over an old one. |
| `CASRefTableRecoveriesRetried` | Number of ref-table loads sent again after a transient store error. Counts resends only. |
| `CASRefTableCacheEvictions` | Number of ref tables dropped from memory to stay within the cache budget. An evicted table is read from the store again on its next use. |
| `CASRefCheckpointsNotAdvanced` | Number of snapshot publications whose checkpoint could not be moved. One per publication. Recovery then replays from an older snapshot and GC trims no ref logs of that table. |
| `CASRefRollbackRemovalsFailed` | Number of refs a failed part write could not remove during rollback. One per ref. They stay live until removed, so GC keeps their blobs. |
| `CASRelinkConfirmationsUnknown` | Number of relink confirmations this server answered "unknown": confirmations it answered for a fetch by relink, and confirmations of its own copy source. One per evaluation of the confirmation rules, for every reason; a confirmation that is asked again counts again. The receiver retries or copies the part. The reason is the `reason` label of `cas_relink_confirmations_total`. |

**Read caches (5)**

| Event | Description |
|---|---|
| `CASPartFolderCacheHits` | Number of part-folder lookups served from the part-folder cache. One per lookup. |
| `CASPartFolderCacheMisses` | Number of part-folder lookups that built the folder view from a manifest. One per lookup, also when the manifest read then fails. |
| `CASManifestDecodeCacheHits` | Number of manifest reads served from the manifest decode cache without a request. One per read. |
| `CASManifestDecodeCacheMisses` | Number of manifest reads that found no cached manifest while the cache was enabled. One per read. |
| `CASManifestDecodeCacheEvictions` | Number of decoded manifests dropped to keep the cache within its byte or entry limit. |

**Garbage collection (13)**

A failed round contributes what it did before it failed. A delete that a failed round made and did not record is counted by the round that next sees the object absent. The deletion counters count decisions per round attempt: an attempt that does not commit can repeat them, and none of them measures space reclaimed.

| Event | Description |
|---|---|
| `CASBlobsCondemned` | Number of blobs GC found unreferenced and marked for deletion. Distinct blobs per round; a blob condemned again after it was spared counts again. Column `blobs_condemned` of `system.cas_gc_log`; one `BlobCondemn` row of `system.cas_log` each. |
| `CASBlobsDeleted` | Number of blob bodies GC confirmed absent after its delete: the store removed the body, or answered that it was already gone. A body that a writer replaced is not counted. Per round attempt: an attempt that does not commit can count a body again in the next attempt. Column `blobs_deleted`; `BlobDelete` rows with `status` `Ok` or `Skipped`. |
| `CASBlobsDeletedBytes` | Payload bytes of the blobs counted by `CASBlobsDeleted`, from the size recorded when each was condemned. Same boundary, so not space reclaimed: it includes bodies that were already gone and bodies counted again after an uncommitted attempt. New. |
| `CASManifestsDeleted` | Number of manifest bodies GC confirmed absent after its delete: of removed parts and of orphans. A batch delete does not say whether a key was already gone, so both cases count. Per round attempt, as `CASBlobsDeleted`. Column `manifests_deleted`; `ManifestDelete` rows with `status` `Ok` or `Skipped`. New. |
| `CASBlobDeletesFailed` | Number of blob deletes that failed with a store error. One per blob per round. The round fails before its commit and the next round repeats the delete. Column `blob_deletes_failed`. |
| `CASBlobsHeaderInvalid` | Number of times GC met a blob body shorter than the blob header of the pool. One per observation, so the same body counts in every round that examines it. GC never deletes such a body. One `BlobHeaderInvalid` row each. |
| `CASGCRoundsSuppressed` | Number of GC rounds that deleted nothing because the round could not prove its view complete. One per round attempt. Key `is_deletion_suppressed` of the `ReduceBlobReferences` phase row. |
| `CASMountsFencedByGC` | Number of mounts the GC leader fenced after their lease expired. Completed fences only. Column `mounts_fenced`; one `MountFence` row each. |
| `CASNamespaceObjectsLeaked` | Number of objects of removed tables GC could not delete or confirm deleted. Counted per object per failed batch, so an object that fails again counts again. They stay in the store. |
| `CASBlobReferenceRemovalsUnmatched` | Number of removed blob references that matched no stored reference when the reducer merged them. One per removal, per round attempt; a removal folded again after an uncommitted attempt counts again. Deletes nothing, and the round still succeeds. Any growth means a removal reached GC without its addition. |
| `CASBlobsPresentAfterDelete` | Number of times the reducer saw a blob body with the version GC had already deleted. One per observation, so the same body counts in every round that examines it. GC keeps the row and deletes nothing more; the round still succeeds. |
| `CASBlobVersionsUnrecognized` | Number of blob observations whose version GC cannot name, so it can key no deletion intent by it and never deletes the body. One per observation, so the same body counts in every round that examines it. The round still succeeds. |
| `CASRefCleanupAuthorityUnverified` | Number of ref cleanup passes that stopped because the catalog or `gc/state` could not be read, `gc/state` was absent, or the catalog was ambiguous. One per stopped pass; the round still succeeds and ref logs stay until a later pass. |

**Mount (5)**

| Event | Description |
|---|---|
| `CASMountLeasesLost` | Number of times this server lost its mount lease. One per transition. Writes to the disk pause until a remount succeeds. |
| `CASMountRemountsFailed` | Number of remount attempts that did not restore the disk. One per attempt. `MountRemount` rows with `status` `Failed`. |
| `CASMountExclusivityViolations` | Number of times a server that believed it owned its mount found another writer in its slot. One per detection. Must stay 0. |
| `CASDisksIdentityLost` | Number of times a disk entered the terminal `identity_lost` state of `system.cas_mounts`. Recover by restart or `SYSTEM CAS FORGET`. |
| `CASDisksVanished` | Number of times a disk entered the terminal `vanished` state: the pool was replaced or forgotten. |

**Logs and shutdown (2)**

| Event | Description |
|---|---|
| `CASLogRowsDropped` | Number of `system.cas_log` and `system.cas_gc_log` rows dropped because the server context was gone when they were made. One per row. |
| `CASTeardownDrainTimeouts` | Number of disk shutdowns that stopped waiting for background work that was still running. Expected 0. |

Increment sites that change, apart from renames:

| Event | Site today | Change |
|---|---|---|
| request cells | none. The old table counts at `CasInstrumentedBackend.h:99-155`, `.cpp:167-179`, after the inner call returns | new events at the same sites, counted also when the inner call throws; a batch counts once; `gc/server-roots/` is its own object. The old table stays beside them until step 5 |
| `CASBlobUploadsRetried` | `CAS/Pool/CasPartWriteTxn.cpp:116`, on every failed attempt | count at the resend, in the retry loop before the next `HEAD` (`CasPartWriteTxn.cpp:414-419`) |
| `CASBlobsDeleted`, `CASBlobsDeletedBytes` | `countRetired(RetiredCount::BodyDeleted)` for every answered delete (`CAS/Gc/CasGc.cpp:716`) | only when the answer is not `Mismatch` (`CasGc.cpp:688-690`); add the entry's size |
| `CASManifestsDeleted` | none | at `++report.manifests_deleted` (`CasGc.cpp:1612`) and for each orphan nomination answered `Removed` or `Gone` (`CasGc.cpp:1685-1688`) |
| `CASBlobsWritten`, `CASBlobsWrittenBytes` | none | next to the `BlobPut` event (`CasPartWriteTxn.cpp:567`), `source.size` |
| `CASBlobsReusedBytes` | none | at `CasPartWriteTxn.cpp:462` (`source.size`) and `:1049` (the manifest entry's `blob_size`; inference: the entry is reachable there) |
| `CASManifestsWritten`, `CASInlineFilesWrittenBytes` | none | next to the `ManifestPut` event (`CasPartWriteTxn.cpp:773`) |
| `CASRelinkConfirmationsUnknown` | the seven sites of the old events ([relink family](#a-relink)) | also at the three sites of `table_not_loaded`, `request_invalid` and `disk_not_ready`, so the event counts every `unknown` answer |

The four alert counters keep their sites under the new names: `CASBlobReferenceRemovalsUnmatched` at `CAS/Gc/CasBlobInDegree.cpp:973`, `CASBlobsPresentAfterDelete` at `:811`, `CASBlobVersionsUnrecognized` at `:649`, `CASRefCleanupAuthorityUnverified` at `CAS/Gc/CasGc.cpp:5066`.

### Label vocabulary of `cas_requests_total` {#a-labels}

Registered with `MetricType::Counter` (`src/Common/DimensionalMetrics.cpp:45-50` shows the form; the default is `Gauge`, `src/Common/DimensionalMetrics.h:102`). Labels: `object`, `request`, `outcome`. Per server process; reset at restart. It counts the same calls as the cells: the sum over `outcome` of one `object` and the requests of one cell equals the cell. At most 7 x 7 x 7 label combinations.

`object`: 7 values, equal to the objects of the cells.

| `object` | Cell object |
|---|---|
| `blob`, `manifest`, `ref`, `intent`, `server_root`, `gc_state`, `other` | `Blob`, `Manifest`, `Ref`, `Intent`, `ServerRoot`, `GCState`, `Other` |

A batch delete whose keys are of more than one object counts under `other`, as its cell is `CASOtherDeleteRequests`. There is no `mixed` value.

`request`: 7 values.

| `request` | Backend call | Cell request |
|---|---|---|
| `put` | `write` without an expected value (create if absent); `publish` | `Put` |
| `compare_and_swap` | `write` with an expected value (replace this version) | `Put` |
| `head` | `head` | `Head` |
| `get` | `read`, `stream` | `Get` |
| `delete` | `remove` of one key, conditional on a version | `Delete` |
| `delete_batch` | `removeManyWriteOnce`: one request of up to 1000 keys | `Delete` |
| `list` | `list`: one page | `List` |

`get_stream` of the first draft is gone: buffered and streamed reads are one value. Lost: the split, which only `staging/` reads and GC run reads use (`ContentAddressedTransaction.cpp:518`, `CAS/Gc/CasBlobInDegree.cpp:447`).

`outcome`: 7 values. Exactly one per call, chosen by the first row that matches.

| # | The call ended with | `outcome` | Requests |
|---|---|---|---|
| 1 | a value: the object, its metadata, a page, the new version, `Removed`, `DeleteMarker`, a batch without an exception | `ok` | all |
| 2 | `RawConflict` on a create | `exists` | `put` |
| 3 | `RawConflict` on a replace; `Mismatch` on a conditional delete | `conflict` | `compare_and_swap`, `delete` |
| 4 | no object: `nullopt` from `head` or `read`; `Gone` from a conditional delete | `miss` | `head`, `get`, `delete` |
| 5 | an exception that is the store's answer "slow down" (HTTP 429, 503 `SlowDown`) | `throttled` | all |
| 6 | an exception that proves the request was not applied: malformed, too large, access denied (`isDefinitelyRefusedWrite`, `CAS/Backend/CasRequests.cpp:266`; for reads, any other 4xx answer) | `refused` | all |
| 7 | any other exception: timeout, connection loss, another 5xx, a local fault, a cancellation before the answer | `unknown` | all |

Notes:

- Rows 1 to 4 are return values, so they cannot coincide with an exception. Rows 5 to 7 are tried in that order.
- `throttled` has no classifier in the backend today; it is new code and closes CAS-169.
- A `stream` call is `ok` when the stream is acquired. A failure while the body is read is not a second count; the retry is a new call.
- `delete_batch` has `ok` or an exception outcome only: the store does not report per-key results to the caller (`CasInstrumentedBackend.cpp:173-178`).
- The retries inside the S3 client are not visible here: the CAS backend makes one attempt per call (`checkConditionalWriteSingleAttemptSupport`, `CasInstrumentedBackend.h:88`).

Combinations and the old events they replace. `<X>` is the old class prefix.

| `request` | `outcome` | Old events |
|---|---|---|
| `put` | `ok` | `CAS<X>Put` (5); `CASBlobIntentPut` (part). `<X>` = `GC` splits into `gc_state` and `server_root` by key, in every row |
| `put` | `exists` | `CAS<X>PutDeduplicated` (5); `CASBlobIntentPut` (part: today both outcomes share the event) |
| `compare_and_swap` | `ok` | `CAS<X>Overwrite` (5). The old name hides that this is a successful conditional replace (`CasInstrumentedBackend.h:143-144`). |
| `compare_and_swap` | `conflict` | `CAS<X>CompareSwapConflict` (5); `CASRequestConflictPause`; `CASRefCatalogConflictPause` (`other`) |
| `compare_and_swap` | every outcome | `CASMountRenewalAttempts` (`server_root`) |
| `put`, `compare_and_swap` | `refused` | `CASConditionalWriteDefiniteFailure`; `CASRequestRefused`; `CASRefAppendDefiniteFailure` (`ref`) |
| `put`, `compare_and_swap` | `unknown` | `CASConditionalWriteUnresolved`; `CASRefCatalogFaultPause` (`other`) |
| `head` | `ok`, `miss` | `CAS<X>Head` (5), `CAS<X>HeadMiss` (5) |
| `get` | `ok` | `CAS<X>Get` (4), `CAS<X>GetStream` (4); `CASBlobIntentGet` |
| `get` | `miss` | new split: today a read of an absent key counts in `CAS<X>Get` |
| `delete` | `ok`, `miss`, `conflict` | `CAS<X>Delete` (5) for single-key deletes; today one event for every answer |
| `delete_batch` | `ok` | `CASBulkDeleteRequests`; `CASBlobIntentDelete` |
| `list` | `ok` | `CAS<X>List` (5); `CASBlobIntentList` |
| any | `throttled` | none |

Lost by the change: the number of keys per object in batch deletes outside GC rows. Inside GC they are `manifests_deleted`, `ref_objects_deleted`, `objects_deleted` and `intents_deleted`.

### The family `cas_relink_confirmations_total` {#a-relink}

Registered with `MetricType::Counter`. Labels: `answer`, `reason`. Per server process.

- **Emitting side:** the server that answers the confirmation, which is the source of a fetch by relink (`ContentAddressedMetadataStorage::confirmExactRef`, `CAS/ContentAddressedMetadataStorage.cpp:2238`) and the server that confirms its own copy source (`Pool::confirmPinnedRef`, `CAS/Pool/CasPool.cpp:2284`). The receiver of a fetch counts nothing here; CAS-123 asks for that side and it is not designed.
- **Counted unit:** one evaluation of the confirmation rules, as the seven events count today. A copy confirmation that is asked again in a later pass counts again (`CasPool.cpp:2296-2320`).

| `answer` | `reason` | Source |
|---|---|---|
| `yes` | `none` | `CAS/Pool/CasRefLedger.cpp:734`, after the mount slot read (`CasPool.cpp:2370`) |
| `no` | `none` | `CasRefLedger.cpp:716`: this server's committed row for the ref is another manifest |
| `unknown` | `ref_mutation_in_flight` | `CasRefLedger.cpp:701`, `:704`; old `CASRelinkConfirmRefusedRefMutationInFlight` |
| `unknown` | `ref_log_writes_blocked` | `CasRefLedger.cpp:686`; old `...LaneWedged` |
| `unknown` | `ref_log_unavailable` | `CasRefLedger.cpp:689-694`; old `...LaneBroken` |
| `unknown` | `table_busy` | `CasRefLedger.cpp:583`, `:597`; old `...StateLockBusy` |
| `unknown` | `mount_not_ready` | `CasRefLedger.cpp:606`, `:665-668`, `:727-731`; old `...MountCannotSpeak` |
| `unknown` | `mount_lease_moved` | `CasPool.cpp:2364`; old `...SlotMoved` |
| `unknown` | `mount_lease_unreadable` | `CasPool.cpp:2356`; old `...SlotUnreadable`. The read failure is rethrown and the caller answers "unknown". |
| `unknown` | `table_not_loaded` | `CasRefLedger.cpp:574`, `:576`: the table is not in memory. Not counted today, by a stated choice (`CasRefLedger.cpp:566-571`). New; gives CAS-249 a home. |
| `unknown` | `request_invalid` | `ContentAddressedMetadataStorage.cpp:2244-2251`: the manifest reference does not parse. Not counted today. New. |
| `unknown` | `disk_not_ready` | `ContentAddressedMetadataStorage.cpp:2254-2259`: the wrapper cannot ask the pool. Not counted today. New; inference: the conditions of that closure were not read. |

Valid pairs are the rows above: 12. `reason` is `none` exactly when `answer` is not `unknown`. The event `CASRelinkConfirmationsUnknown` equals the sum of all ten `unknown` rows.

## Appendix B: `system.cas_log` {#appendix-b}

### B.1 Columns {#b-columns}

41 columns: the list of the spec's `cas_log` section, in its order.

Missing-value rule (R3.10), stated per column in its comment:

- An identity that does not apply to the row: empty string, 0, or an empty array. Rounds, writer epochs and attempt counts start at 1, so 0 is never a real value.
- A measure that applies and is not known, or that the row type does not have: `NULL`. Zero is a measured zero.
- `counters`: a key that is absent is unavailable, not zero. Read with `mapContains`.

Comments are the text for the table definition (R3.11): meaning, unit, missing-value rule; then the enum values. For `event_type` the enum list is 36 lines, one per value: the value and the sentence of the "Meaning" column of B.3. Those lines are part of the comment in the source; this table does not repeat them.

| # | Column | Type | Comment |
|---|---|---|---|
| 1 | `hostname` | `LowCardinality(String)` | Hostname of the server that made the row. |
| 2 | `event_date` | `Date` | Date of the event. |
| 3 | `event_time` | `DateTime` | Time of the event. |
| 4 | `event_time_microseconds` | `DateTime64(6)` | Time of the event with microseconds, taken when the event is made, not when the row is flushed. |
| 5 | `query_id` | `String` | Query that caused the event. Empty for background work. |
| 6 | `thread_id` | `UInt64` | Thread that made the event. |
| 7 | `thread_name` | `String` | Name of that thread. |
| 8 | `disk_name` | `LowCardinality(String)` | Name of the CAS disk. A cache or other wrapper disk reports its base CAS disk. |
| 9 | `server_root_id` | `LowCardinality(String)` | Server root of the server that made the row. Never empty. |
| 10 | `event_type` | `Enum8` | Operation the row records. Written when the operation ends, `status` saying how. Exceptions, each written at its own point: the finding rows `BlobHeaderInvalid` and `ForeignInterference` when the finding is made; `GCManifestBatch` when its round attempt ends or fails; the start markers `BuildStart` and `PoolMemberRemovalStart` when the operation begins. Enum list: 36 values, one line each, for example `BlobDelete`: GC deleted the body of a condemned blob. |
| 11 | `status` | `Enum8('Ok' = 1, 'Skipped' = 2, 'Conflict' = 3, 'Deferred' = 4, 'Failed' = 5)` | How the operation ended. `Ok`: it completed the operation `event_type` names. `Skipped`: nothing to do, the object was already in the wanted state. `Conflict`: another writer changed or holds the object, so it was not done. `Deferred`: not done now; a later round or run repeats it. `Failed`: it ended with an error, see `error_code`. |
| 12 | `reason_code` | `Enum8` | Class of the case, for the cases a reader selects on that `event_type` and `status` do not separate. `None`: the row needs no class. Enum list: 20 values (B.8). |
| 13 | `error_code` | `Int32` | Error code when `status` is `Failed`, and the code of the exception thrown on `Conflict`. 0: no error. |
| 14 | `error` | `String` | Message for `error_code`, with the runtime detail. Empty: no error. |
| 15 | `reason` | `LowCardinality(String)` | Why the operation ended this way: one fixed sentence per case, for people. Not an interface; select on `event_type`, `status` and `reason_code`. |
| 16 | `namespace` | `String` | Namespace of the table the operation concerns. Empty: the operation concerns no single namespace. |
| 17 | `ref_name` | `String` | Name of the ref, which is the part name. Empty: no ref. |
| 18 | `new_ref_name` | `String` | On `RefMove`: the name of the ref after the move. Empty on other rows. |
| 19 | `manifest_id` | `String` | Manifest the operation concerns, as `<writer_epoch>:<build_sequence>:<ordinal>` in decimal. Empty: no manifest. |
| 20 | `old_manifest_id` | `String` | On `RefRepoint`: the manifest the ref pointed at before. Empty on other rows. |
| 21 | `blob_hash` | `String` | Blob the operation concerns, as `<algorithm>:<hex digest>`, for example `cityhash128:0f3a...`. Empty: no single blob. |
| 22 | `object_version` | `String` | Version of the stored object the decision was made on, as `<dialect>:<value>`, for example `etag:"a1b2"`. Empty: no object was observed. |
| 23 | `old_object_version` | `String` | On `BlobCondemn` of a blob whose body was written again: the version condemned before. Empty on other rows. |
| 24 | `object_key` | `String` | Store key of the object when it is neither a blob nor a manifest. Empty otherwise: `blob_hash` or `manifest_id` names the object. |
| 25 | `build_id` | `String` | Build the operation belongs to, 32 hex characters. Empty outside a build. |
| 26 | `ref_log_id` | `String` | Ref log record of the namespace, as `<writer_epoch hex>-<sequence hex>`, as in the object key. Empty: no record. |
| 27 | `target_server_root_id` | `String` | Server root the operation is about when it is not the one that made the row: the fenced mount, the removed member. Empty otherwise. |
| 28 | `writer_epoch` | `UInt64` | Writer epoch of the mount, build or precommit the operation concerns. 0: none. |
| 29 | `namespace_life_id` | `String` | Catalog incarnation of the namespace, 32 hex characters, as the key of the fold seal's namespace lives. Filled on the GC rows that work on one life: `ManifestActivate`, `ManifestRelease`, `GCManifestBatch`, `NamespaceFoldHold`, `DeadPrecommitSkip`. Empty on other rows. |
| 30 | `round` | `UInt64` | GC round that the attempt making the row works toward; `round` of `system.cas_gc_log`. Whether the attempt committed it is `is_committed` of its `RoundFinish` row. 0 on rows made outside GC and on rows of an attempt that has no number yet. |
| 31 | `round_id` | `String` | GC round attempt that made the row. Join with `system.cas_gc_log` on (`hostname`, `disk_name`, `round_id`). Empty on rows made outside GC. |
| 32 | `condemn_round` | `UInt64` | On `BlobDeleteSchedule`, `BlobSpare` and `BlobDelete`: the round that condemned the blob, from its condemned row. 0 on other rows. |
| 33 | `payload_bytes` | `Nullable(UInt64)` | Bytes of the file or files the operation concerns, without any envelope. `NULL`: not known, or the row type has no payload. |
| 34 | `stored_bytes` | `Nullable(UInt64)` | Size of the stored object, envelope included. `NULL`: not known, or the row type has no stored object. |
| 35 | `duration_microseconds` | `Nullable(UInt64)` | Duration of the operation in microseconds. `NULL`: the row type measures none. |
| 36 | `attempts` | `UInt32` | Attempts made for the operation, the first one included. 0: the row type counts none. |
| 37 | `blob_hashes` | `Array(String)` | On manifest rows: `blob_hash` of every file of the part stored as a blob, in manifest order. A blob used by two files appears twice. Empty on other rows. |
| 38 | `blob_payload_bytes` | `Array(UInt64)` | On manifest rows: payload bytes of each blob. Aligned by index with `blob_hashes`. Empty on other rows. |
| 39 | `inline_files` | `Nullable(UInt64)` | On manifest rows: number of files stored inside the manifest. `NULL` on other rows. |
| 40 | `inline_payload_bytes` | `Nullable(UInt64)` | On manifest rows: payload bytes of those files. `NULL` on other rows. |
| 41 | `counters` | `Map(LowCardinality(String), UInt64)` | Totals of an operation, on its summary row: `GCStateRebuild`, `PoolMemberRemoval`, `GCManifestBatch`. Keys in B.6. Empty on other rows; an absent key is unavailable, not zero. |

Against the first draft:

- Added: `old_manifest_id`, `old_object_version`, `round_id`, `stored_bytes`, `counters`, `reason_code`, `namespace_life_id`, `condemn_round`.
- Renamed: `size_bytes` to `payload_bytes`; `blob_sizes` to `blob_payload_bytes`; `inline_bytes` to `inline_payload_bytes`. The duration column is in microseconds (R3.6).
- Dropped, because the spec does not list them: `server_uuid`, `renewal_sequence`. Their facts are now lost from columns (B.5).
- `inline_files`, `inline_payload_bytes` are `Nullable`: a part with no inline file has 0, a row that is not a manifest row has `NULL`.
- `reason` stays `LowCardinality(String)`: rule R3.4 makes it text for people. A case that a reader selects on and that `event_type` and `status` do not separate has a `reason_code` (B.8).

Which size a row fills, and from where:

| Row type | `payload_bytes` | `stored_bytes` |
|---|---|---|
| `BlobWrite` | size of the source file (`source.size`, `CAS/Pool/CasPartWriteTxn.cpp:576`) | `payload_bytes` plus `blob_header_len` of the pool |
| `BlobReuse` | size of the source file (`CasPartWriteTxn.cpp:471`); at the trust site the manifest entry's `blob_size` (`CasPartWriteTxn.cpp:1050-1057` fills none today) | size from the `HEAD` when the body was observed; `NULL` at the trust site, which makes no request |
| `ManifestWrite` | sum of `blob_payload_bytes` plus `inline_payload_bytes`: the files of the part | encoded size of the manifest body as written (new: the site at `CasPartWriteTxn.cpp:773` records no size today) |
| `ManifestActivate`, `ManifestRelease` | as `ManifestWrite`, from the body the fold read | size of the body the fold read |
| `ManifestDelete` | `NULL` | `NULL`: a batch delete observes no size |
| `BlobCondemn`, `BlobDeleteSchedule`, `BlobSpare`, `BlobDelete` | `HEAD` size minus `blob_header_len`, as the condemned row keeps it (`CAS/Gc/CasGc.cpp:2624-2632`) | the `HEAD` size |
| `BlobHeaderInvalid` | `NULL`: the body is shorter than its header | the `HEAD` size (`CasGc.cpp:2618`); today this is the `size` key |
| `ManifestRead` (failures) | `NULL` | `NULL` |
| `GCManifestBatch` | `NULL`; the sums are in `counters` | `NULL` |
| all other types | `NULL` | `NULL` |

Notes:

- `manifest_id` is decimal and `ref_log_id` is hex, although both start with the same writer epoch. Each matches its object key.
- `object_version` has two renderers today (`renderIncarnation` and `Etag::render`). One form remains: `<dialect>:<value>`.
- `reason` texts today hold function names (`dropRef:`, `stageManifest:`), codes (`R1:`), invariant tags (`INV-NO-DANGLE`), a runtime string at `ForeignInterference` (`CAS/Pool/CasPool.cpp:2016`) and a class label `manifest-trust` (`CasPartWriteTxn.cpp:1057`). The fixed sentences have none; a runtime part goes to `error`.

### B.2 Old columns {#b-old-columns}

| Old column | Fate |
|---|---|
| `hostname`, `event_date`, `event_time`, `event_time_microseconds` | kept |
| `event_type` | kept; `LowCardinality(String)` becomes `Enum8`, values are operation names in PascalCase |
| `disk_name` | kept |
| `namespace` | kept; the comment no longer says `roots/` |
| `ref_name` | kept |
| `object_kind` | removed: repeats `event_type`. Every new type names its object. |
| `object_hash` | split by content: blob id to `blob_hash`; manifest triple to `manifest_id`; store key (orphan sweep) to `manifest_id`, since the nomination has the id (`CasGc.cpp:1668-1671`) |
| `token` | split by content: object version to `object_version`; build id (5 types) to `build_id` |
| `round` | kept; `round_id` added next to it |
| `generation` | removed: repeats key `generation` of the `CommitRound` row of `system.cas_gc_log` for the same `round_id`. Today it holds `snap_generation` on some events and `snap_generation + 1` on others. |
| `at_version` | renamed to `ref_log_id` and retyped: it held the ref-log sequence, not a manifest version |
| `outcome` | split into `status` (5 values) and `reason`; mapping in B.4 |
| `reason` | kept; fixed sentences only |
| `thread_id` | kept; `thread_name` added |
| `query_id` | kept |
| `detail` | removed; every key in B.5 |

### B.3 Event types {#b-event-types}

36 types: the 35 of the first draft under operation names (R3.5), and `GCManifestBatch`. They come from the 40 emitted old types. On the stabilization branch `gc_anomaly` is already gone (commit `640061b28a97`), so that tree has 55 old types, 15 never emitted.

Naming: `<Object><Operation>`, the operation as a noun or bare verb, never a past participle. A row is written when its operation ends. The exceptions of R3.5, with their emission boundary:

| Type | Kind | Written |
|---|---|---|
| `BlobHeaderInvalid` | finding, always `Failed` | when GC meets the short body |
| `ForeignInterference` | finding, always `Conflict` | when the server finds the foreign object, before it fences itself |
| `GCManifestBatch` | summary | once per namespace, when the round attempt ends, also when it fails (volume rule below) |
| `BuildStart` | start marker | when the part write begins |
| `PoolMemberRemovalStart` | start marker | when `SYSTEM CAS DROP POOL MEMBER` begins; `PoolMemberRemoval` is the row of its end |

Columns every row fills: the standard ones, `disk_name`, `server_root_id`, `event_type`, `status`, `reason_code` (`None` unless the table names it), `reason`. GC rows also fill `round_id`. The table lists the others. "Meaning" is the line for the enum list of the column comment.

| # | Type | Old types | Meaning | `status` values | Columns filled |
|---|---|---|---|---|---|
| 1 | `BuildStart` | `build_start` | A part write began. | `Ok` | `ref_name`, `build_id`, `writer_epoch` |
| 2 | `BlobWrite` | `blob_put`; `blob_reuse_resurrect` merged: it always precedes a `blob_put` whose reason says the same | A blob body was published. | `Ok` | `blob_hash`, `build_id`, `payload_bytes`, `stored_bytes`, `reason_code` |
| 3 | `BlobReuse` | `blob_reuse_adopt`, both sites | A part write found the body present and uploaded nothing. | `Ok` | `blob_hash`, `payload_bytes`, `reason_code`; `object_version`, `stored_bytes` when the body was observed |
| 4 | `ManifestWrite` | `manifest_put` | A part manifest was published. | `Ok` | `namespace`, `manifest_id`, `object_version`, `payload_bytes`, `stored_bytes`, `blob_hashes`, `blob_payload_bytes`, `inline_files`, `inline_payload_bytes` |
| 5 | `PrecommitAdd` | `precommit` | An unfinished part was recorded in the ref log, so GC keeps its blobs. | `Ok` | `namespace`, `ref_name`, `build_id` |
| 6 | `RefPublish` | `build_publish` | A part became visible under its name. | `Ok` | `namespace`, `ref_name`, `manifest_id`, `build_id` |
| 7 | `RefRepoint` | `ref_repoint` | A ref was pointed at another manifest. | `Ok` | `namespace`, `ref_name`, `manifest_id`, `old_manifest_id` |
| 8 | `RefMove` | `ref_move` | A ref was renamed. | `Ok` | `namespace`, `ref_name`, `new_ref_name`, `manifest_id`, `ref_log_id` |
| 9 | `RefDrop` | `ref_drop` | A ref was removed. | `Ok` | `namespace`, `ref_name`, `manifest_id`, `ref_log_id` |
| 10 | `BuildAbort` | `build_abort` | A part write ended without publishing. | `Ok` | `build_id` |
| 11 | `PrecommitRemove` | `precommit_removed`, `precommit_reclaim` merged: who removed it is the `reason` | The record of an unfinished part was removed. | `Ok` | `namespace`, `ref_name`, `manifest_id`, `writer_epoch` (of the precommit), `reason_code` |
| 12 | `RefResolve` | `ref_resolve`, failures only | A ref could not be resolved to a manifest. Successful resolves write no row. | `Failed` | `namespace`, `ref_name`, `error_code`, `error` |
| 13 | `ManifestRead` | `read_missing`; `corrupt_decode` at the two reader sites; failures only | A read could not use a manifest: it is absent or does not decode. | `Failed` | `manifest_id`, `error_code`, `error` |
| 14 | `ManifestActivate` | `root_add`: all rows of one manifest become one row (D5) | GC accepted, in this attempt, a record that makes a ref or an unfinished part use the manifest; its references count from then on. | `Ok` | `namespace`, `namespace_life_id`, `manifest_id`, `ref_log_id`, `round`, `payload_bytes`, `stored_bytes`, `blob_hashes`, `blob_payload_bytes`, `inline_files`, `inline_payload_bytes` |
| 15 | `ManifestRelease` | `root_remove`: all rows of one manifest become one row (D5) | GC accepted, in this attempt, a record after which nothing uses the manifest; its references are removed. | `Ok` | as `ManifestActivate` |
| 16 | `BlobCondemn` | `blob_retire`; `indegree_zero`, `gc_retire_observe`, `blob_retire_replaced` merged | GC found a blob unreferenced and marked it for deletion. | `Ok`; `Skipped`: the body was already absent | `blob_hash`, `object_version`, `old_object_version`, `round`, `payload_bytes`, `stored_bytes` |
| 17 | `BlobDeleteSchedule` | `gc_recheck_verdict` with `pending` | GC confirmed the deletion intent of a condemned blob; a later round deletes the body. | `Ok` | `blob_hash`, `object_version`, `round`, `condemn_round`, `payload_bytes`, `stored_bytes` |
| 18 | `BlobSpare` | `gc_recheck_verdict` with `spared` | A condemned blob was referenced again and GC left it alone. | `Ok` | `blob_hash`, `object_version`, `round`, `condemn_round`, `payload_bytes`, `stored_bytes` |
| 19 | `BlobDelete` | `blob_delete`; `gc_recheck_verdict` with `standing` merged | GC deleted the body of a condemned blob. | `Ok`: removed. `Skipped`: already absent. `Conflict`: a writer stored a new version, nothing deleted | `blob_hash`, `object_version`, `round`, `condemn_round`, `payload_bytes`, `stored_bytes` |
| 20 | `BlobIntentAdopt` | `blob_intent_adopt` | GC found a deletion intent it had no record of and took it over. | `Ok` | `blob_hash`, `object_version`, `round`, `reason_code` |
| 21 | `BlobIntentDelete` | `blob_intent_delete` | GC deleted a deletion intent. | `Ok` | `blob_hash`, `object_version`, `round`, `reason_code` |
| 22 | `BlobHeaderInvalid` | `corrupt_decode` at the GC site | GC met a blob body shorter than the blob header of the pool. It neither condemns nor deletes it. | `Failed`, `error_code` = `CORRUPTED_DATA` | `blob_hash`, `object_version`, `round`, `stored_bytes`, `reason_code`, `error_code`, `error` |
| 23 | `ManifestDelete` | `manifest_delete`, both sites | GC deleted a manifest body. | `Ok`: confirmed absent after the delete. `Skipped`: an orphan found already absent. `Conflict`: an orphan whose version changed | `namespace`, `manifest_id`, `object_version`, `round` |
| 24 | `NamespaceFoldHold` | `gc_fold_clamp` with `held` and `clamped` | GC stopped reading the reference changes of a namespace at one record. It deletes nothing of the pool until the record is readable. | `Deferred` | `namespace`, `namespace_life_id`, `ref_log_id`, `attempts`, `round`; `manifest_id` when a missing manifest body is the cause |
| 25 | `DeadPrecommitSkip` | `gc_fold_clamp` with `dead_precommit_skipped` | GC ignored the record of an unfinished part whose writer is proven gone. | `Skipped` | `namespace`, `namespace_life_id`, `manifest_id`, `ref_log_id`, `round` |
| 26 | `MountFence` | `gc_fence_out` | The GC leader fenced a mount whose lease expired. | `Ok` | `target_server_root_id`, `round` |
| 27 | `GCStateRebuild` | `gc_rebuild` | `SYSTEM CAS GC REBUILD` rebuilt the GC state from the refs. | `Ok`; `Failed`: refused, nothing rebuilt (new row, CAS-142) | `round`, `counters`, `error_code`, `error` |
| 28 | `MountClaim` | `mount_claim`; `mount_conflict` at the claim and adopt sites (`CAS/Pool/CasServerRoot.cpp:1046-1132`, `:1769-1789`) | A server took its mount slot at start or after a restart. | `Ok`, `Conflict` | `writer_epoch`, `reason_code`, `error_code`, `error` |
| 29 | `MountLeaseRenew` | `watermark_renew`; `mount_conflict` at the renewal sites (`CasServerRoot.cpp:1862-1907`) | A mount lease renewal that needed a retry, or failed. Clean renewals write no row. | `Ok`, `Conflict`, `Failed` | `writer_epoch`, `attempts`, `duration_microseconds`, `reason_code`, `error_code`, `error` |
| 30 | `MountRemount` | `mount_remount` | A server tried to take its mount again after losing the lease. | `Ok`, `Failed` | `writer_epoch`, `attempts`, `error_code`, `error` |
| 31 | `MountRelease` | `mount_release` | A server gave up its mount. | `Ok` | `reason_code` |
| 32 | `ForeignInterference` | `foreign_interference` | The server found an object that only another writer in its slot could have made. It fences itself and remounts. | `Conflict`, `error_code` = `CAS_OWNERSHIP_CONFLICT` | `namespace` when known, `object_key`, `error_code`, `error` |
| 33 | `PoolMemberRemovalStart` | `member_decommission` with `begin` | `SYSTEM CAS DROP POOL MEMBER` began. | `Ok` | `target_server_root_id` |
| 34 | `NamespaceRemove` | `member_decommission` with `namespace_removed` | A namespace of a removed pool member was marked for removal. | `Ok` | `namespace`, `target_server_root_id` |
| 35 | `PoolMemberRemoval` | `member_decommission` with `end` | `SYSTEM CAS DROP POOL MEMBER` ended. | `Ok`: the member is retired. `Deferred`: namespaces wait for GC | `target_server_root_id`, `counters` |
| 36 | `GCManifestBatch` | none | GC accepted, in this attempt, more manifest activations and releases of one namespace than a round logs one by one. One row per namespace and attempt, for the manifests that got no row of their own. | `Ok` | `namespace`, `namespace_life_id`, `ref_log_id` (the last record covered), `round`, `counters` |

Contracts for the two finding types (reviewer rows B.3 #22, #32):

- `BlobHeaderInvalid`: `error_code` is `CORRUPTED_DATA`; `error` is "body of N bytes is shorter than the blob header of M bytes". The `reason` says whether the blob is referenced again.
- `ForeignInterference`: today the site sets a runtime `reason` and no code (`CAS/Pool/CasPool.cpp:2003-2018`). New: `error_code` is `CAS_OWNERSHIP_CONFLICT` (1039, `src/Common/ErrorCodes.cpp:698`), `error` is the runtime description, `reason` is one fixed sentence.

`RefResolve` (reviewer simplification): today both sites write a row for every successful resolve (`CAS/Pool/CasRefLedger.cpp:434`, `CAS/Parts/PartFolderAccess.cpp:242`). After the change a row is written only when the resolve throws. Inference: the failing paths of the two functions were not read; the row is new there. Lost: the history of successful resolves.

**Volume rule.** Applies to manifest rows: `ManifestActivate` and `ManifestRelease`.

- A round writes at most 1000 manifest rows per namespace. The 1000 are the first ones, in the order of the ref log.
- Beyond that the round writes one `GCManifestBatch` row for the namespace, with `counters` over the manifests that got no row, and no further manifest row for that namespace in that round.
- The rule needs one counter per namespace for the length of the round and no durable state. It covers a first fold of a large table over any number of rounds, and any other mass change, such as a dropped table with many parts.
- Rows are written when their ref log record is accepted into the round attempt (the merge at `CAS/Gc/CasGc.cpp:3738-3745`), not when the manifest body is read. Today the per-reference rows are emitted at the read (`CasGc.cpp:1822`), so a record that a hold drops still writes rows, in every round that retries it.
- **Abort contract.** A manifest row records a transition accepted by this attempt, not one that GC committed. A later ref-fold abort clears every accepted change of the attempt (`CasGc.cpp:3990-4020`), and an attempt can fail before its commit; its rows stay. `is_committed` of the `RoundFinish` row with the same `round_id` tells. The next attempt that accepts the same record writes its rows again.
- The pending `GCManifestBatch` rows are written when the attempt ends, also when it throws: at the catch boundary of C.3, before the `RoundFinish` row. `system.cas_log` is asynchronous and can drop rows (`CASLogRowsDropped`), so a summary row is not guaranteed durable.
- Lost above the limit: which manifests were activated or released. The ref log has them; `counters` has the totals.
- A namespace and attempt with a `GCManifestBatch` row, in an attempt whose fold was not aborted: `manifests_activated` of the `ReadRefChanges` row equals the `ManifestActivate` rows plus the `manifests_activated` counter.

Old types with no row in the new table:

| Old type | Fate |
|---|---|
| `gc_fold_begin` | deleted: the `RoundStart` and phase rows of `system.cas_gc_log` say it (R1) |
| `gc_fold_end` | deleted: the `RoundFinish` row says it |
| `gc_fence` with `floor` | deleted: keys of the `CheckMountLeases` phase row |
| `gc_fence` with `deferred` | deleted: `status` = `Deferred` of the `RoundFinish` row and keys of the `PlanFold` row |
| `blob_forget`, `ref_publish`, `root_repoint`, `gc_retire_decision`, `gc_cursor_advance`, `gc_shard_reclaim`, `gc_anomaly`, `gc_lease_acquire`, `gc_lease_steal`, `gc_lease_heartbeat`, `gate_revalidate`, `gate_resurrect`, `dangling_access`, `corrupt_dangle`, `snap_journal_incoherent`, `exception` | deleted, never emitted (16). The name `RefPublish` is reused for old `build_publish`. |

Count check: the 40 emitted old types are 37 that map into the first 35 types and 3 that move to `system.cas_gc_log` (`gc_fold_begin`, `gc_fold_end`, `gc_fence`).

Volume against today:

- A blob condemned and deleted: 6 rows become 3 or 4.
- A part of N blob files: N `root_add` rows become 1 `ManifestActivate` row with N array elements.
- A first fold of a namespace of M parts: M times N rows become at most 1001 rows per round attempt.
- Ref resolves: one row per resolve becomes none.

### B.4 `status` and the old outcome words {#b-status}

`status` is `Enum8('Ok' = 1, 'Skipped' = 2, 'Conflict' = 3, 'Deferred' = 4, 'Failed' = 5)`. Five values still fit operation names: each reads as "the operation `<event_type>` ended `<status>`".

| Value | Definition | Sets `error_code` | What a reader does |
|---|---|---|---|
| `Ok` | The operation `event_type` names completed. For a finding or a start marker (B.3), the row was made. | no | nothing |
| `Skipped` | Nothing was done because nothing was needed: the object was already absent, already present, or provably dead. | no | nothing |
| `Conflict` | Not done: another writer changed or holds the object. No retry by this operation. | when an exception is thrown | look for the other writer |
| `Deferred` | Not done now: a later round or a later run of the statement repeats it. | no | wait; investigate if it repeats |
| `Failed` | Ended with an error. | always | read `error_code` and `error` |

Boundaries between neighbours:

- `Skipped` against `Ok`: `Ok` completed the named operation, which may change nothing in the store (`BlobReuse`, `BuildStart`); `Skipped` found the operation unnecessary because the object was already in the wanted state.
- `Conflict` against `Failed`: a conflict is an answer of the protocol (a lost race, a foreign owner). A failure is an error of the store, the data or the server.
- `Deferred` against `Failed`: a deferred operation has no error and is expected to succeed later without action.
- Counters: `blobs_deleted` equals the `BlobDelete` rows with `Ok` or `Skipped`; `manifests_deleted` equals the `ManifestDelete` rows with `Ok` or `Skipped`.

The matrix has 53 distinct outcome words. Mapping of every word:

| Old type | Old word | New type | `status` | What is lost |
|---|---|---|---|---|
| `blob_put` | `published` | `BlobWrite` | `Ok` | |
| `blob_reuse_adopt` | `observed` | `BlobReuse` | `Ok` | |
| `blob_reuse_adopt` | `adopt` | `BlobReuse` | `Ok` | the word; `reason_code` = `TrustedByManifest` |
| `blob_reuse_resurrect` | `intent_present` | `BlobWrite` | `Ok` | the separate row; `reason_code` = `IntentPresent` |
| `blob_retire` | `retired` | `BlobCondemn` | `Ok` | |
| `blob_retire_replaced` | `replaced` | `BlobCondemn` | `Ok` | nothing: `old_object_version` holds the version condemned before |
| `blob_delete` | `deleted` | `BlobDelete` | `Ok` | |
| `blob_delete` | `absent` | `BlobDelete` | `Skipped` | |
| `blob_delete` | `replaced` | `BlobDelete` | `Conflict` | |
| `blob_intent_adopt` | `candidate` | `BlobIntentAdopt` | `Ok` | the word; the `reason` says the body has the version of the intent |
| `blob_intent_adopt` | `standing` | `BlobIntentAdopt` | `Ok` | the word; `reason_code` = `BodyAbsentOrReplaced` |
| `blob_intent_delete` | `deleted` | `BlobIntentDelete` | `Ok` | |
| `manifest_delete` | `deleted_or_absent` | `ManifestDelete` | `Ok` | nothing: a batch delete cannot tell the two apart |
| `manifest_delete` | `deleted` | `ManifestDelete` | `Ok` | |
| `manifest_delete` | `absent` | `ManifestDelete` | `Skipped` | |
| `manifest_delete` | `replaced` | `ManifestDelete` | `Conflict` | |
| `ref_drop` | `ok` | `RefDrop` | `Ok` | |
| `ref_repoint` | `repointed` | `RefRepoint` | `Ok` | |
| `ref_move` | `ok` | `RefMove` | `Ok` | |
| `root_add` | `edge_added` | `ManifestActivate` | `Ok` | the file path of each blob (D5) |
| `root_remove` | `edge_removed` | `ManifestRelease` | `Ok` | the file path of each blob (D5) |
| `gc_fold_end` | `ok` | no row | | the row; `RoundFinish` of `system.cas_gc_log` |
| `gc_retire_observe` | `present` | `BlobCondemn` | `Ok` | the time of the `HEAD` apart from the time of the decision |
| `gc_retire_observe` | `absent` | `BlobCondemn` | `Skipped` | |
| `gc_recheck_verdict` | `standing` | `BlobDelete` | `Ok` or `Skipped` | the explicit statement that only the intent remains; the `BlobDelete` row implies it |
| `gc_recheck_verdict` | `spared` | `BlobSpare` | `Ok` | |
| `gc_recheck_verdict` | `pending` | `BlobDeleteSchedule` | `Ok` | |
| `gc_fence` | `floor` | no row | | the row; keys `mounts_live`, `mounts_terminated`, `mounts_already_fenced` and column `mounts_fenced` |
| `gc_fence` | `deferred` | no row | | the row; `status` = `Deferred` of `RoundFinish` |
| `gc_fence_out` | `fenced` | `MountFence` | `Ok` | |
| `gc_rebuild` | `performed` | `GCStateRebuild` | `Ok` | nothing: the totals are in `counters` |
| `gc_fold_clamp` | `held` | `NamespaceFoldHold` | `Deferred` | |
| `gc_fold_clamp` | `clamped` | `NamespaceFoldHold` | `Deferred` | the word; `manifest_id` is filled and the `reason` names the missing body |
| `gc_fold_clamp` | `dead_precommit_skipped` | `DeadPrecommitSkip` | `Skipped` | |
| `build_start` | `started` | `BuildStart` | `Ok` | |
| `build_publish` | `promoted` | `RefPublish` | `Ok` | |
| `build_abort` | `cancelled` | `BuildAbort` | `Ok` | the word; the `reason` says the namespace was removed |
| `build_abort` | `abandoned` | `BuildAbort` | `Ok` | the word; the `reason` says the build was abandoned |
| `precommit` | `ok` | `PrecommitAdd` | `Ok` | |
| `watermark_renew` | `recovered` | `MountLeaseRenew` | `Ok` | |
| `watermark_renew` | `failed` | `MountLeaseRenew` | `Failed` | |
| `mount_remount` | `ok` | `MountRemount` | `Ok` | |
| `mount_remount` | `failed` | `MountRemount` | `Failed` | |
| `mount_claim` | `mint`, `reclaim`, `adopt`, `rejoin_mount_rewrite`, `rejoin_owner` | `MountClaim` | `Ok` | nothing: `reason_code` = `Mint`, `Reclaim`, `Adopt`, `RejoinMountRewrite`, `RejoinOwner` |
| `mount_release` | `self_fenced`, `farewell` | `MountRelease` | `Ok` | `farewell`: nothing, `reason_code` = `Farewell`. `self_fenced`: the word; `reason_code` = `None`, the `reason` sentence says it |
| `mount_conflict` | `foreign_owner`, `newer_epoch`, `same_epoch_occupied`, `live_double_start`, `adopt`, `fenced_by_gc` (claim sites) | `MountClaim` | `Conflict` | `fenced_by_gc`: nothing, `reason_code` = `FencedByGC`. The others: the word; one `reason` sentence per word. The two meanings of `adopt` end. |
| `mount_conflict` | `fenced_by_gc` (renewal site), `same_epoch_state_uncertain`, `superseded`, `foreign_writer`, `vanished` | `MountLeaseRenew` | `Conflict` | `fenced_by_gc`, `foreign_writer`, `vanished`: nothing, `reason_code` = `FencedByGC`, `ForeignWriter`, `Vanished`. The others: the word; one `reason` sentence per word |
| `member_decommission` | `begin` | `PoolMemberRemovalStart` | `Ok` | |
| `member_decommission` | `namespace_removed` | `NamespaceRemove` | `Ok` | the per-namespace counts of refs and precommits |
| `member_decommission` | `end` | `PoolMemberRemoval` | `Ok` or `Deferred` | |
| `ref_resolve` | `resolved` | no row | | the row: successful resolves are not logged |
| `read_missing` | `missing` | `ManifestRead` | `Failed` | the word; `error_code` is `FILE_DOESNT_EXIST` |
| `corrupt_decode` | `corrupt` | `ManifestRead` | `Failed` | the word; `error_code` is `CORRUPTED_DATA` |
| `corrupt_decode` | `spared`, `carried` | `BlobHeaderInvalid` | `Failed` | the word; `reason_code` = `BlobReferencedAgain` for `spared`, `None` for `carried` |

Types that set no outcome today: `manifest_put` (`ManifestWrite`, `Ok`), `indegree_zero` (merged into `BlobCondemn`), `gc_fold_begin` (no row), `precommit_removed` and `precommit_reclaim` (`PrecommitRemove`, `Ok`), `foreign_interference` (`ForeignInterference`, `Conflict`).

The comment of `outcome` lists `resurrect`, `zeroed`, `skipped`; no site emits them.

### B.5 `detail` keys {#b-detail}

70 keys: 27 become a column, 11 become keys of `counters`, 6 become a `system.cas_gc_log` key or column, 26 are dropped. The first draft dropped 36.

| Key | Old event types | Fate | Where it goes, or why it is dropped |
|---|---|---|---|
| `action` | `blob_put`, `blob_reuse_adopt` | dropped | repeats `event_type` (`BlobWrite` or `BlobReuse`) |
| `already_fenced` | `gc_fence` | `cas_gc_log` | `CheckMountLeases`.`mounts_already_fenced`; the `gc_fence` row is deleted |
| `anomalies` | `gc_fold_end` | dropped | repeats `cas_gc_log` column `namespaces_held`; the `gc_fold_end` row is deleted |
| `attempt_no` | `mount_remount` | column | `attempts`: the number of this remount attempt, the first is 1 |
| `attempts_sent` | `watermark_renew` | column | `attempts` |
| `branch` | `mount_claim`, `mount_conflict`, `mount_release` | dropped | repeats `outcome`; the word becomes a `reason_code` where a reader selects on it, else the `reason` sentence (B.4) |
| `build_id` | `blob_put` | column | `build_id` |
| `build_seq` | `build_abort`, `build_publish`, `build_start`, `precommit` | dropped | repeats `build_id`, which names the build; `manifest_id` carries the sequence once a manifest exists |
| `changed_shards` | `gc_fence` | `cas_gc_log` | `PlanFold`.`namespaces_changed`; the `gc_fence` row is deleted |
| `clamped_shards` | `gc_rebuild` | `counters` | `namespaces_clamped` of `GCStateRebuild` |
| `classification` | `watermark_renew` | column | `reason_code` for the five classifications a test selects on (B.8); `reason`, one fixed sentence per classification |
| `code` | `corrupt_decode`, `read_missing` | column | `error_code` |
| `committed` | `member_decommission` | dropped | per-namespace split of `refs_removed`; `counters` holds the totals on the summary row only; read by one gtest |
| `committed_refs` | `gc_rebuild` | `counters` | `refs_committed` of `GCStateRebuild` |
| `condemn_round` | `blob_delete`, `gc_recheck_verdict` | column | `condemn_round`: the `BlobCondemn` row of the blob can be rotated away or on another server |
| `dst_ref` | `ref_move` | column | `new_ref_name` |
| `edges` | `gc_rebuild` | `counters` | `blob_references` of `GCStateRebuild` |
| `elapsed_ms` | `watermark_renew` | column | `duration_microseconds` |
| `envelope` | `corrupt_decode` | dropped | constant of the pool (`blob_header_len`) |
| `epoch` | `build_start` | column | `writer_epoch` |
| `error` | `mount_remount` | column | `error` |
| `expected` | `gc_fold_clamp` | column | `ref_log_id` |
| `fenced_now` | `gc_fence` | `cas_gc_log` | column `mounts_fenced`; the `gc_fence` row is deleted |
| `force` | `gc_rebuild` | `counters` | `is_forced` of `GCStateRebuild` |
| `holder_epoch` | `mount_claim`, `mount_conflict` | column | `writer_epoch` |
| `holder_expires_at_ms` | `mount_claim`, `mount_conflict` | dropped | never read by tests; `expires_at` of `system.cas_mounts` while the holder lives; the conflict's `error` text states it |
| `holder_hostname` | `mount_claim`, `mount_conflict` | dropped | never read by tests; `hostname` of `system.cas_mounts`; the conflict's `error` text states it |
| `holder_pid` | `mount_claim`, `mount_conflict` | dropped | never read by tests; `process_id` of `system.cas_mounts`; the conflict's `error` text states it |
| `holder_seq` | `mount_claim`, `mount_conflict` | dropped | no `renewal_sequence` column in the spec's list; `renewal_sequence` of `system.cas_mounts` while the holder lives; the conflict's `error` text states it |
| `holder_uuid` | `mount_claim`, `mount_conflict` | dropped | no `server_uuid` column in the spec's list; `server_uuid` of `system.cas_mounts` while the holder lives; the conflict's `error` text states it |
| `key` | `blob_delete`, `blob_intent_adopt`, `blob_intent_delete`, `corrupt_decode`, `foreign_interference` | column | `object_key` on `ForeignInterference`; dropped on the four blob types: repeats `blob_hash` (with `object_version` for an intent key) |
| `life` | `gc_fold_clamp` | column | `namespace_life_id` |
| `live` | `gc_fence` | `cas_gc_log` | `CheckMountLeases`.`mounts_live`; the `gc_fence` row is deleted |
| `live_precommits` | `gc_rebuild` | `counters` | `precommits_live` of `GCStateRebuild` |
| `live_writer_epoch` | `precommit_reclaim` | dropped | repeats `writer_epoch` of the latest `MountClaim` row of this server |
| `log` | `gc_fold_clamp` | column | `ref_log_id` |
| `manifest_ref_instance` | `root_add`, `root_remove` | column | `manifest_id` |
| `member_retired` | `member_decommission` | column | `status` of `PoolMemberRemoval`: `Ok` when retired, `Deferred` when not |
| `namespace` | `member_decommission` | column | `namespace` |
| `namespaces` | `gc_rebuild` | `counters` | `namespaces` of `GCStateRebuild` |
| `namespaces_pending_gc` | `member_decommission` | `counters` | `namespaces_pending_gc` of `PoolMemberRemoval`; `status` = `Deferred` says it is non-zero |
| `namespaces_removed` | `member_decommission` | `counters` | `namespaces_removed` of `PoolMemberRemoval` |
| `old_manifest` | `ref_repoint` | column | `old_manifest_id` |
| `owner_life` | `member_decommission`, `mount_claim` | dropped | read by two gtests only; the `Information` log line of the claim states it |
| `path` | `root_add`, `root_remove` | dropped | decision D5: file paths are not stored |
| `precommits` | `member_decommission` | dropped | per-namespace split of `precommits_removed`; `counters` holds the totals on the summary row only; read by one gtest |
| `publication_reason` | `blob_put` | column | `reason_code`: `IntentPresent`, `VersionUnrecognized`; `None` for `absent`. And `reason` |
| `remaining_confirmed_budget_ms` | `watermark_renew` | dropped | never read by tests or docs |
| `remount_attempt_no` | `watermark_renew` | dropped | repeats `attempts` of the `MountRemount` row of the same episode; read by two gtests |
| `resolved_through` | `gc_fold_clamp` | dropped | the cursor is in the fold seal (`cas-inspect`) and in the `Error` log line; one gtest checks that the key exists |
| `retired_life` | `mount_claim` | dropped | read by one gtest; the `Information` log line of the claim states it |
| `retired_uuid` | `mount_claim` | dropped | read by one gtest; the `Information` log line of the claim states it |
| `retry_count` | `gc_fold_clamp` | column | `attempts`, plus one: the key counts retries, the column counts attempts |
| `rounds_since_last_fold` | `gc_fence` | `cas_gc_log` | `PlanFold`.`rounds_deferred_before`; the `gc_fence` row is deleted |
| `seq` | `watermark_renew` | dropped | no `renewal_sequence` column in the spec's list; `renewal_sequence` of `system.cas_mounts` |
| `server_root_id` | `foreign_interference`, `gc_fence_out`, `member_decommission`, `mount_claim`, `mount_conflict`, `mount_release`, `mount_remount`, `watermark_renew` | column | `server_root_id` where it is the emitter (6 types); `target_server_root_id` on `MountFence` and the pool-member rows |
| `server_uuid` | `member_decommission`, `mount_claim` | dropped | no `server_uuid` column in the spec's list; `server_uuid` of `system.cas_mounts`; the `Information` log line of the claim states it |
| `shards` | `gc_fold_end`, `gc_rebuild` | `counters` | `gc_shards` of `GCStateRebuild`; dropped on `gc_fold_end`, whose row is deleted |
| `site` | `corrupt_decode`, `read_missing` | dropped | a function name; the `error` text names the cause; read by one gtest |
| `size` | `blob_put`, `blob_reuse_adopt`, `corrupt_decode` | column | `payload_bytes` on `BlobWrite` and `BlobReuse`; `stored_bytes` on `BlobHeaderInvalid`, where the key holds the `HEAD` size |
| `staged` | `build_abort` | dropped | never read by tests or docs |
| `stale_writer_epoch` | `precommit_reclaim` | column | `writer_epoch` |
| `step` | `mount_remount` | column | `reason` (one fixed sentence per remount step) |
| `superseded_token` | `blob_retire_replaced` | column | `old_object_version` |
| `terminated` | `gc_fence` | `cas_gc_log` | `CheckMountLeases`.`mounts_terminated`; the `gc_fence` row is deleted |
| `transport` | `blob_put` | dropped | never read; loses streamed upload against server-side copy |
| `unowned_alive_manifests` | `gc_rebuild` | `counters` | `manifests_unowned` of `GCStateRebuild` |
| `warnings` | `member_decommission` | `counters` | `warnings` of `PoolMemberRemoval` (a count); the texts are in the `Warning` log and in `warnings` of the statement result |
| `write_attempt_id` | `watermark_renew` | dropped | internal id of one lease write; read by three gtests, one integration test and one soak card, which compare it with the slot body |
| `writer_epoch` | `mount_remount`, `watermark_renew` | column | `writer_epoch` |

"Never read by tests" was checked with `git grep` for `detail['<key>']` and `detail.at("<key>")` over the five reader directories and `docs/`.

Facts that now have a home and were lost in the first draft:

- the previous manifest of a repointed ref (`old_manifest_id`);
- the previous version of a blob condemned again (`old_object_version`);
- the totals of a GC state rebuild and of a pool member removal (`counters`);
- the round attempt of every GC row (`round_id`);
- the round that condemned a deleted, scheduled or spared blob (`condemn_round`);
- the namespace life of a hold and of manifest rows (`namespace_life_id`).

Facts still lost:

| Fact | Keys | Why |
|---|---|---|
| streamed upload against server-side copy | `transport` | no column; never read |
| identity of the other holder in a mount conflict: uuid, hostname, process id, lease expiry, renewal sequence | `holder_uuid`, `holder_hostname`, `holder_pid`, `holder_expires_at_ms`, `holder_seq`, `seq`, `server_uuid` | the spec's column list has no `server_uuid` and no `renewal_sequence`. The conflict's `error` text states them; `system.cas_mounts` shows a holder while it lives |
| the cursor a hold has resolved through | `resolved_through` | in the fold seal (`cas-inspect`) and in the `Error` log line |
| id of one lease write | `write_attempt_id` | internal; read by three gtests, one integration test and one soak card, which compare it with the slot body |
| per-namespace counts of a member removal | `committed`, `precommits` | `counters` is for the one summary row; the totals are there |
| lives retired by a claim | `owner_life`, `retired_life`, `retired_uuid` | in the `Information` log line of the claim |

### B.6 Keys of `counters` {#b-counters}

snake_case; counts are named for the entity; sizes end in `_bytes`, the unit last; 0 or 1 values start with `is_`. The names are those of the statement result where the statement has the column (Appendix E.2).

| Row type | Key | Meaning | Old `detail` key |
|---|---|---|---|
| `GCStateRebuild` | `generation` | snapshot generation the rebuild committed | column `generation` |
| | `namespaces` | namespaces read | `namespaces` |
| | `namespaces_clamped` | namespaces whose reading stopped at an unreadable record | `clamped_shards` |
| | `gc_shards` | GC shards of the pool | `shards` |
| | `refs_committed` | committed refs read | `committed_refs` |
| | `precommits_live` | unfinished parts whose writer is alive | `live_precommits` |
| | `manifests_unowned` | manifests present that no ref or unfinished part uses and that are too new to delete | `unowned_alive_manifests` |
| | `blob_references` | references counted | `edges` |
| | `is_forced` | 1 for `FORCE` | `force` |
| | `is_baseline_absent` | 1 when no earlier GC state was found | event `CASGCRebuildVirginByEnumeration` |
| `PoolMemberRemoval` | `namespaces_removed` | namespaces marked for removal by this run | `namespaces_removed` |
| | `namespaces_already_removed` | namespaces found already removed | statement column |
| | `namespaces_pending_gc` | namespaces that wait for GC; non-zero gives `status` = `Deferred` | `namespaces_pending_gc` |
| | `refs_removed` | committed refs removed | statement column `committed_refs_removed` |
| | `precommits_removed` | records of unfinished parts removed | statement column |
| | `manifests_removed` | manifest bodies removed | statement column `manifest_debris_removed` |
| | `staging_objects_removed` | staged uploads removed | statement column |
| | `mount_objects_removed` | objects of the mount slot removed | statement column `mountpoint_objects_removed` |
| | `warnings` | number of warnings; the texts are in the statement result and the `Warning` log | `warnings` |
| `GCManifestBatch` | `manifests_activated` | manifests without a row of their own whose activation this attempt accepted | none |
| | `manifests_released` | manifests without a row of their own whose release this attempt accepted | none |
| | `blob_references_added` | references of the activated ones | none |
| | `blob_references_removed` | references of the released ones | none |
| | `activated_payload_bytes` | payload bytes of all files of the activated ones, blob and inline | none |
| | `released_payload_bytes` | payload bytes of all files of the released ones | none |

### B.7 Representation of `blob_hashes` {#b-blob-hashes}

A digest is 16 or 32 bytes: `BlobDigest` stores 32 bytes for `sha256` and uses 16 for `cityhash128` and `xxh3-128` (`CAS/Primitives/CasBlobDigest.h:79-83`). A manifest may mix algorithms. So `Array(FixedString(16))` cannot hold every pool.

| | Option 1: text | Option 2: binary |
|---|---|---|
| Columns | `blob_hashes Array(String)`, each `<algorithm>:<hex>` | `blob_hashes Array(FixedString(32))` zero-padded, plus `blob_hash_algorithms Array(Enum8)` |
| Bytes per element in memory | 44 + 8 for a 128-bit hash; 71 + 8 for `sha256` | 32 + 1 |
| Bytes per element on disk | near 17 to 20 for a 128-bit hash after `ZSTD` (inference, not measured) | 16 to 32: digests do not compress |
| Find the manifests of a blob | `WHERE has(blob_hashes, 'cityhash128:0f3a...')` | `unhex`, `toFixedString`, and a check of the algorithm at the same index |
| Join with `blob_hash` of other rows | `ARRAY JOIN blob_hashes AS blob_hash` and an equality join | a conversion on one side of every join |

Decision of the spec: option 1, `Array(String)`. R3.2 asks one format for `blob_hash` across tables and tools. `blob_payload_bytes` is aligned with it by index (R3.13).

### B.8 Values of `reason_code` {#b-reason-codes}

`Enum8`, 20 values. A value exists only where a test or tool selects on the distinction today and `event_type`, `status` and the other columns do not give it. `None` = 0 on every other row. Readers are at `8a212b543b62`; "A #n" is the row of [All 216 events](#a-all-events) with its reader letters.

| Value | Event types | Meaning | Reader that needs it |
|---|---|---|---|
| `None` = 0 | all | the row needs no class | |
| `IntentPresent` = 1 | `BlobWrite` | published over a body that has a deletion intent | `CASBlobReuseIntentPresent`, A #83 (g3 i1 q1 s5) |
| `VersionUnrecognized` = 2 | `BlobWrite` | published because the observed version names no incarnation | `CASBlobReuseTokenRejected`, A #84 (g2 s4) |
| `TrustedByManifest` = 3 | `BlobReuse` | reused without a request, trusted through a published manifest | `CASBlobAdoptTrusted`, A #210 (g1 s2) |
| `BlobReferencedAgain` = 4 | `BlobIntentDelete`, `BlobHeaderInvalid` | the blob was referenced again: the intent goes, or the short body is spared | `CASGCIntentDeletedOnSpare`, A #78 (g2); outcome `spared` of `corrupt_decode`: `gtest_cas_gc_intents.cpp:3234` |
| `BodyAbsentOrReplaced` = 5 | `BlobIntentAdopt` | the adopted intent's body is gone or has another version | outcome `standing`: `gtest_cas_gc_intents.cpp:2906`, `:2930` |
| `StaleWriter` = 6 | `PrecommitRemove` | removed because its writer epoch is stale, not by its writer | `CASRefStalePrecommitsReclaimed`, A #40 (g1) |
| `Mint` = 7 | `MountClaim` | a new mount in an empty slot | branch `mint`: `gtest_cas_heartbeat.cpp:708` |
| `Reclaim` = 8 | `MountClaim` | the slot taken back from an expired holder | outcome `reclaim`: `gtest_cas_mount.cpp:1581`, `gtest_cas_pool.cpp:2722` |
| `Adopt` = 9 | `MountClaim` | the server's own live slot taken over at start | branch `adopt`: `gtest_cas_heartbeat.cpp:745` |
| `RejoinMountRewrite` = 10 | `MountClaim` | a removed member rejoined: the mount slot was rewritten | outcome `rejoin_mount_rewrite`: `gtest_cas_decommission.cpp:2713` |
| `RejoinOwner` = 11 | `MountClaim` | a removed member rejoined: the owner object was rewritten | outcome `rejoin_owner`: `gtest_cas_decommission.cpp:2714` |
| `Farewell` = 12 | `MountRelease` | the server released its slot on a clean stop | branch `farewell`: `gtest_cas_heartbeat.cpp:753` |
| `FencedByGC` = 13 | `MountClaim`, `MountLeaseRenew` | the GC leader had fenced the slot | branch `fenced_by_gc`: `gtest_cas_heartbeat.cpp:837`, `:890` |
| `ForeignWriter` = 14 | `MountLeaseRenew` | another writer holds the slot | outcome `foreign_writer`: `gtest_cas_pool.cpp:2253`; `CASMountReleaseSkippedForeignOccupant`, A #200 (g2) |
| `CommittedAfterRetry` = 15 | `MountLeaseRenew` | the renewal committed after more than one attempt | classification `committed_after_retry`: `gtest_cas_event_log.cpp:265` |
| `CommittedByRead` = 16 | `MountLeaseRenew` | the renewal's outcome was unknown and a read proved it committed | `CASMountRenewalResolved`, A #193 (g1 i1 s1) |
| `LeaseDeadlineExceeded` = 17 | `MountLeaseRenew` | the renewal ran out of lease time | classification `external_lease_deadline`: `gtest_cas_event_log.cpp:322`, `:492`; `CASMountRenewalDeadlineExceeded`, A #195 (g1 s1) |
| `DeterministicFailure` = 18 | `MountLeaseRenew` | the renewal failed with an error that a retry cannot fix | classification `deterministic_failure`: `gtest_cas_event_log.cpp:470` |
| `Vanished` = 19 | `MountLeaseRenew` | the pool or the slot is gone | classification `vanished`: `gtest_cas_event_log.cpp:572` |

- The classification words are those of `terminalClassificationName` and `deliverMountRenewObservability` (`CAS/Pool/CasServerRoot.cpp:327-378`) and of `publicationReasonWord` (`CAS/Pool/CasPartWriteTxn.cpp:89-96`).
- Not coded, because no reader selects on them: the other mount claim, conflict and release words, the two `BuildAbort` words, the other renewal classifications, `CASRemountHeldTransient`. Their `reason` sentences stay.
- Not coded, because another column separates them: a blob condemned again (`old_object_version`), a hold on a missing body (`manifest_id`), a rebuild without a baseline (`counters['is_baseline_absent']`).
- The meanings of `Mint`, `Reclaim`, `Adopt`, `RejoinMountRewrite` and `RejoinOwner` are read from the gtests above; the claim code was not read for this table.

## Appendix C: `system.cas_gc_log` {#appendix-c}

### C.1 Columns {#c-columns}

32 columns. Row kinds: `RoundStart` (S), `Phase` (P), `RoundFinish` (F). Every row of one round attempt has the same `round_id`; rows join on (`hostname`, `disk_name`, `round_id`) (R3.12).

Comments are the text for the table definition (R3.11). For `phase` the enum list is 19 lines, one per value: the value and the sentence of the "What it does" column of C.3; those lines are part of the comment in the source. Missing values: a counter column is 0 on rows that do not fill it and is read from `RoundFinish` rows only; an identity that does not apply is empty or 0; a key absent from `phase_metrics` is unavailable, while an event absent from `ProfileEvents` is zero.

| # | Column | Type | Filled on | Comment |
|---|---|---|---|---|
| 1 | `hostname` | `LowCardinality(String)` | S P F | Hostname of the server running the round. |
| 2 | `event_date` | `Date` | S P F | Date of the event. |
| 3 | `event_time` | `DateTime` | S P F | Time of the event. |
| 4 | `event_time_microseconds` | `DateTime64(6)` | S P F | Time of the event with microseconds: the start of the attempt on `RoundStart`, the end of the phase or attempt on the other rows. |
| 5 | `query_id` | `String` | S P F | Query id of the `SYSTEM CAS GC RUN` statement for a `Manual` round. Empty for a `Scheduled` round. |
| 6 | `thread_id` | `UInt64` | S P F | Thread running the round. |
| 7 | `thread_name` | `String` | S P F | Name of that thread. |
| 8 | `disk_name` | `LowCardinality(String)` | S P F | Name of the CAS disk. A wrapper disk reports its base CAS disk. |
| 9 | `server_root_id` | `LowCardinality(String)` | S P F | Server root of this server in the pool. |
| 10 | `gc_id` | `String` | S P F | Id of the GC scheduler of this server process, 32 hex characters. The GC lease names its holder by this id. |
| 11 | `event_type` | `Enum8('RoundStart' = 1, 'Phase' = 2, 'RoundFinish' = 3)` | S P F | Kind of row. `RoundStart`: a round attempt began. `Phase`: one phase of it ended. `RoundFinish`: the attempt ended. |
| 12 | `round_id` | `String` | S P F | Id of the round attempt, 32 hex characters. Never empty; an attempt that never led or never committed has one too. |
| 13 | `round` | `UInt64` | P F | Round number the attempt works toward: the committed round plus one, known once `AcquireLease` ends. A deferred or failed attempt keeps its number, so several attempts can carry one number; `is_committed` says which one committed it. 0: no number yet. |
| 14 | `is_committed` | `UInt8` | F | 1 when this attempt replaced `gc/state` with round `round`; set at the successful replacement (`CAS/Gc/CasGc.cpp:1470`). An attempt that fails after it, in a cleanup phase, has 1; a failed or deferred attempt before it has 0. 0 on `RoundStart` and `Phase` rows. |
| 15 | `trigger` | `Enum8('Scheduled' = 1, 'Manual' = 2)` | S P F | What started the attempt. `Scheduled`: the background timer. `Manual`: `SYSTEM CAS GC RUN`. |
| 16 | `status` | `Enum8('Started' = 1, 'Ok' = 2, 'NotLeader' = 3, 'Deferred' = 4, 'Aborted' = 5, 'Cancelled' = 6, 'Failed' = 7)` | S P F | How the attempt or the phase ended. `Started`: the attempt began; only on `RoundStart`. `Ok`: the attempt committed, or the phase returned. `NotLeader`: another server holds the GC lease. `Deferred`: too little changed, nothing was folded. `Aborted`: a transient error; the next round retries. `Cancelled`: cut short by `SYSTEM CAS GC STOP`, a killed query or shutdown. `Failed`: a non-transient error, or an exception that ended the phase. |
| 17 | `error_code` | `Int32` | P F | Error code when `status` is `Aborted`, `Cancelled` or `Failed`. 0: no error. |
| 18 | `error` | `String` | P F | Message for `error_code`. Empty: no error. |
| 19 | `duration_microseconds` | `UInt64` | P F | Wall-clock time of the phase on `Phase`, of the attempt on `RoundFinish`, in microseconds. 0 on `RoundStart`. Phases do not add up to the attempt: work between phases has no row. |
| 20 | `phase` | `Enum8` | P | Phase of a `Phase` row; `None` on the other rows. Enum list: `None` = 0 and 18 phases, one line each, for example `DeleteScheduledBlobs`: deletes the bodies of blobs an earlier round scheduled. |
| 21 | `blobs_condemned` | `UInt64` | F | Blobs this attempt found unreferenced and marked for deletion. |
| 22 | `blobs_scheduled_for_deletion` | `UInt64` | F | Condemned blobs whose deletion intent this attempt confirmed. A later round deletes them. |
| 23 | `blobs_deleted` | `UInt64` | F | Blob bodies confirmed absent after their delete: removed by this attempt, or found already gone. |
| 24 | `blobs_already_absent` | `UInt64` | F | Of `blobs_deleted`, the bodies the store reported already gone. |
| 25 | `blobs_replaced` | `UInt64` | F | Blob bodies not deleted because a writer had stored a new version. Not part of `blobs_deleted`. |
| 26 | `blobs_spared` | `UInt64` | F | Condemned blobs that were referenced again and left alone. |
| 27 | `blob_deletes_failed` | `UInt64` | F | Blob deletes that failed with a store error. Non-zero fails the attempt before its commit. |
| 28 | `manifests_deleted` | `UInt64` | F | Manifest bodies confirmed absent after their delete: of removed parts and of orphans. |
| 29 | `mounts_fenced` | `UInt64` | F | Mounts with an expired lease that this attempt fenced. |
| 30 | `namespaces_held` | `UInt64` | F | Namespaces whose reference changes GC could not read past one record, after this attempt. Non-zero suppresses deletion. Details: `NamespaceFoldHold` rows of `system.cas_log` with the same `round_id`. |
| 31 | `ProfileEvents` | `Map(LowCardinality(String), UInt64)` | P F | Events of the work executed between the start and the end of the phase (`Phase`) or of the attempt (`RoundFinish`), GC pool threads included. An absent key is zero. |
| 32 | `phase_metrics` | `Map(LowCardinality(String), UInt64)` | P | Counts and times a phase measures for itself. Keys in C.4. Empty on the other rows; an absent key is unavailable, not zero. |

Round counters, one definition on every surface (R3.9). The same word means the same count in this table, in `SYSTEM CAS GC RUN`, in the events and in `system.cas_log`.

| Counter | Definition | Event | `cas_log` rows | Increment sites that change |
|---|---|---|---|---|
| `blobs_condemned` | distinct blobs marked for deletion in this attempt | `CASBlobsCondemned` | `BlobCondemn`, `Ok` | none (`CAS/Gc/CasGc.cpp:2661-2662`) |
| `blobs_scheduled_for_deletion` | condemned blobs whose intent was confirmed in this attempt | none | `BlobDeleteSchedule` | none |
| `blobs_deleted` | bodies confirmed absent after the delete: answer `Removed` or `Gone` | `CASBlobsDeleted` | `BlobDelete`, `Ok` or `Skipped` | `report.deleted += tally.deleted` (`CasGc.cpp:1392`) becomes `tally.deleted + tally.absent`; the event moves off "every answered delete" (`:716`) |
| `blobs_already_absent` | of those, answer `Gone` | none | `BlobDelete`, `Skipped` | none (`CasGc.cpp:1393`) |
| `blobs_replaced` | answer `Mismatch`: nothing deleted | none | `BlobDelete`, `Conflict` | none (`CasGc.cpp:1394`) |
| `manifests_deleted` | manifest bodies confirmed absent after the delete, of removed parts and of orphans | `CASManifestsDeleted` | `ManifestDelete`, `Ok` or `Skipped` | today only removed parts count (`CasGc.cpp:1612`); add the orphan nominations answered `Removed` or `Gone` (`CasGc.cpp:1685-1688`), which today are a separate tally |
| `blob_deletes_failed` | deletes that failed with a store error | `CASBlobDeletesFailed` | none; the `RoundFinish` row has the error | none (`CasGc.cpp:726-727`) |

"Confirmed absent" is what the store's answer proves. A batch delete of manifests returns no per-key answer (`CasGc.cpp:1606-1609`), so the count is of keys that are gone after the call, whoever removed them. No counter claims "physically deleted by this round".

### C.2 Old columns {#c-old-columns}

| Old column | Fate |
|---|---|
| `hostname`, `event_date`, `event_time`, `event_time_microseconds` | kept |
| `event_type` | kept; values renamed: `Start` to `RoundStart`, `Finish` to `RoundFinish`; `Phase` keeps its name |
| `disk_name`, `server_root_id`, `gc_id`, `trigger`, `round_id` | kept |
| `round` | kept; now also filled on phase rows. Redefined as the target round: a deferred attempt shows `state.round + 1`, not the last committed round (`CAS/Gc/CasGc.cpp:1060`); the commit is `is_committed`. Today a nonzero `round` on a failed `Finish` row is the proof of commit (`CAS/Gc/CasGcScheduler.cpp:280-283`); that use moves to `is_committed` |
| `outcome` | renamed to `status`; values in C.3 |
| `candidates_marked` | removed: always equal to `entries_condemned`; both are incremented together (`CasGc.cpp:2661-2662`) |
| `objects_deleted` | renamed to `blobs_deleted` and redefined: it now includes `objects_absent` |
| `objects_absent` | renamed to `blobs_already_absent` |
| `objects_replaced` | renamed to `blobs_replaced` |
| `objects_spared` | renamed to `blobs_spared` |
| `manifests_deleted` | kept and redefined: it now includes orphan manifests |
| `entries_condemned` | renamed to `blobs_condemned` |
| `entries_intent_confirmed` | renamed to `blobs_scheduled_for_deletion` |
| `entries_bodies_deleted` | removed: equals `blobs_deleted` + `blobs_replaced` (`CasGc.cpp:685-717`) |
| `entries_body_delete_failed` | renamed to `blob_deletes_failed` |
| `fence_outs` | renamed to `mounts_fenced` |
| `anomalies` | replaced by `namespaces_held`, filled from the old key `tables_held` (`CasGc.cpp:4089`). Lost: the raw count of recorded anomalies, which also counts a malformed ref key; key `is_ref_folding_aborted` shows that case. |
| `duration_ms` | renamed to `duration_microseconds`; now also the phase duration |
| `error`, `error_code` | kept; order as in `system.blob_storage_log` |
| `ProfileEvents` | kept; now the counters of the round's thread group (spec, "Attribution of pool work") |
| `phase` | kept; `LowCardinality(String)` becomes `Enum8` |
| `phase_duration_microseconds` | removed: `duration_microseconds` of the phase row. No precision is lost. |
| `phase_metrics` | kept; keys in C.4 |
| `entries_graduated` (`ALIAS`) | removed: old name of `entries_intent_confirmed` |
| `entries_redeleted` (`ALIAS`) | removed: old name of `entries_bodies_deleted` |
| `entries_redelete_failed` (`ALIAS`) | removed: old name of `entries_body_delete_failed` |

New columns: `query_id`, `thread_id`, `thread_name`, `is_committed`, `status` on phase rows, `namespaces_held`.

### C.3 `status` and `phase` {#c-status-phase}

`status`, 7 values:

| Value | Rows | Meaning | Old `outcome` |
|---|---|---|---|
| `Started` | S | The attempt began. The row is written at the start, so no end is known. | `Unknown` |
| `Ok` | P F | Round: the attempt committed. Phase: the phase function returned without an exception. | `Success` |
| `NotLeader` | F | Another server holds the GC lease. | `NotALeader` |
| `Deferred` | F | Too little changed; nothing was folded. | `Deferred` |
| `Aborted` | F | A transient error; the next round retries. | `Aborted` |
| `Cancelled` | P F | Cut short by `SYSTEM CAS GC STOP`, a killed query or shutdown. | `Stopped` |
| `Failed` | P F | Round: a non-transient error. Phase: an exception ended the phase, transient or not. | `Error` |

- `Stopped` becomes `Cancelled`: one word for a round and for a phase, and `Stopped` stays the name of a scheduler state in `system.cas_gc`.
- A phase row has `Ok`, `Failed` or `Cancelled`. Today a phase row does not say how the phase ended.
- `Ok` on a phase row does not mean the phase did useful work: a cleanup phase that catches a store error and goes on returns normally. Its keys say what it did (`is_time_budget_exhausted`, `is_stopped_lease_lost`).

**Where a phase failure is recorded.** The timer cannot know the exception: its destructor runs during unwinding with no access to the code or the message (`CAS/Gc/CasGcPhaseTimer.h:52-73`).

1. A timer destroyed while an exception is in flight (`std::uncaught_exceptions` above its value at construction) does not emit. It hands its record (phase, start, duration, keys so far) to the phase sink as "open".
2. Before a phase takes its final snapshot it waits for the pool jobs it issued, on success and on failure (spec, "Attribution"). The fold's read-ahead outlives its phases today (`CAS/Gc/CasGc.cpp:2426`; its destructor waits, `CAS/Gc/CasGcReadAhead.cpp:44`); the wait moves to the phase end.
3. The one catch boundary is the existing handler of `CasGcScheduler::runRoundLogged` (`CAS/Gc/CasGcScheduler.cpp:346-367`). It already has `getCurrentExceptionCode`, `getCurrentExceptionMessage` and the round's classification (`:348-359`). It emits every open phase row with that `error_code` and `error`, `status` = `Cancelled` when the round is `Cancelled` and `Failed` otherwise, then the `RoundFinish` row, then rethrows (`:366`).
4. The round is called at `CasGcScheduler.cpp:322`. No phase body is restructured.
5. The pending `GCManifestBatch` rows of B.3 are written at the same boundary, before the `RoundFinish` row.

**Completed work of a failed phase.** The open record carries only the keys the timer holds at the throw. Today the looping phases set their keys after the loop, so a throw in a later chunk drops the keys of the chunks that completed (for example `DeleteReleasedManifests`: the chunks are flushed at `CAS/Gc/CasGc.cpp:1602-1627`, the keys set at `:1638-1641`). New rule: a looping phase writes its counting keys into the timer at each update point below, the same points as the live keys of D.6. A key set once at the end of the phase stays there: it describes the whole phase, and a failed phase lacks it.

| Phase | Loop | Update point | Keys set there; today set at |
|---|---|---|---|
| `ReconcileNamespaceCatalog` | the catalog writes of `CatalogLifecycleReconciler::reconcile` (called at `:6389`) | each catalog write, through a callback | `namespace_catalog_rows_removed`, `namespace_creations_cancelled`; `:922-923` |
| `ReadRefChanges` | the walk of each namespace | when a namespace ends (`:3937`, `:3954`) | `ref_logs_applied`, `namespaces_folded`, `namespaces_clamped`, `ref_transactions_opened`, `ref_transactions_accepted`, `manifests_activated`, `manifests_released`, the six read-ahead counts; `:4077-4083`, `:4130-4132` |
| `ReduceBlobReferences` | the shard loop (`:4623`) | each GC shard finished | `shards_carried`, `shards_reduced`, `blob_deletes_decided`, `intents_adopted`, `intents_created`, `intents_found_existing`, `intents_unconfirmed`, `intents_retained_for_referenced_blobs`; `:4725-4736` |
| `DeleteScheduledBlobs` | the batches of delete jobs (`:799-836`) | each batch, after its answers are applied | `blob_deletes_scheduled`, `blob_deletes_failed`, `intents_deleted`; `:1158-1159`, `:1315` |
| `CommitRound` | the prune loop of `pruneSupersededGenerations` (`:5187-5189`) | each generation pruned | `generations_pruned`; `:1446` |
| `ReclaimUnusedGenerations` | the generation loop (`:1533`) | each generation reclaimed | `generations_reclaimed`, `objects_deleted`; `:1562-1563` |
| `DeleteReleasedManifests` | the chunk loop and `flush` (`:1602-1637`) | each chunk, after its batch delete returned | `manifests_planned`, `released_manifests_deleted`; `:1638-1639` |
| `DeleteOrphanManifests` | the nominations (`:1659`) | each nominated manifest | `orphan_manifests_deleted`, `orphan_manifests_already_absent`, `build_floor_lookups`, `build_floor_reads`; `:1694-1698` |
| `DeleteRemovedNamespaceObjects` | the page loop (`:495`) | each page | `objects_listed`, `objects_deleted`; `:526-527` |
| `DeleteFoldedRefObjects` | the namespaces (`:4918`) and their delete chunks (`:5075`) | each delete chunk; each namespace | `ref_objects_planned`, `ref_objects_deleted`, `namespaces_skipped`, `chunks_under_catalog_change`; `:1728-1733` |

The other phases are one to a few requests or an in-memory step (D.6); their keys are set at their end. Not established: whether `reconcile` can call back after each write without a change of its interface.

Phases do not nest, so at most one row is open at a throw (inference from the timer sites below; `ListDeletionIntents` ends before `ReduceBlobReferences` starts, `CasGc.cpp:4420-4447`).

`phase` is `Enum8` with `None` = 0 and 18 phases in execution order. One naming pattern: `<Verb><Object>`, what the phase does.

Where each phase runs: all in `CAS/Gc/CasGc.cpp`. `R` = `Gc::runRegularRound` (`:843`), `F` = `Gc::fold` (`:2415`), `J` = `Gc::runNamespaceJanitor` (`:478`).

| # | Phase | Old name | What it does | Runs in | Timer starts, ends |
|---|---|---|---|---|---|
| 1 | `AcquireLease` | `lease` | Acquires or renews the GC lease in `gc/state`. | R | `:856`, end of its block |
| 2 | `ReconcileNamespaceCatalog` | `pre_fold_ref_drain` | Removes catalog rows of fully removed namespaces; cancels namespace creations that cannot finish. | R | `:913`, end of its block |
| 3 | `CheckMountLeases` | `heartbeat_floor` | Reads every mount lease; fences the expired ones. | R | `:943`, end of its block |
| 4 | `PlanFold` | `defer_decision` | Lists the ref objects, builds the plan of namespaces to read, decides whether the round folds. | R | `:1011`, end of its block |
| 5 | `ReadParentSeal` | `parent_seal_read` | Reads the seal of the previous generation. | R | `:1111`, end of its block |
| 6 | `GroupRefObjects` | `fold_ref_group` | Groups the listed ref objects by namespace, in memory. | F | `:2441`, `:2512` |
| 7 | `LoadFoldState` | `fold_seal_read` | Loads what the previous seal records: namespaces, cursors, runs. | F | `:2532`, `:2824` |
| 8 | `ReadRefChanges` | `fold_ref_intake` | Reads the new ref log records and their manifests; turns them into changes of blob references. | F | `:2875`, `:4141` |
| 9 | `ListDeletionIntents` | `intent_sweep_list` | Lists one page of deletion intents, to find those GC has no record of. | F | `:4420`, end of its block |
| 10 | `ReduceBlobReferences` | `fold_reduce` | Merges the reference changes into each GC shard; condemns blobs left without a reference; writes and confirms deletion intents. | F | `:4447`, `:4771` |
| 11 | `WriteFoldSeal` | `fold_seal_write` | Writes the seal of the new generation. | F | `:4821`, end of its block |
| 12 | `DeleteScheduledBlobs` | `pending_deletes` | Deletes the bodies of blobs an earlier round scheduled; writes the outcome logs. | R | `:1151`, `:1406` |
| 13 | `CommitRound` | `round_commit` | Commits the round in `gc/state`; prunes old generations. | R | `:1421`, `:1479` |
| 14 | `ReclaimUnusedGenerations` | `handoff_reclaim` | Deletes generations the new seal stopped using. | R | `:1509`, end of its block |
| 15 | `DeleteReleasedManifests` | `manifest_deletes` | Deletes the manifest bodies of removed parts. | R | `:1579`, end of its block |
| 16 | `DeleteOrphanManifests` | `orphan_sweep` | Deletes manifests that no ref uses, from one page of the manifest listing. | R | `:1655`, end of its block |
| 17 | `DeleteRemovedNamespaceObjects` | `namespace_cleanup` | Deletes ref objects of namespaces that are no longer in the catalog, one page at a time. | J | `:481`, end of the function |
| 18 | `DeleteFoldedRefObjects` | `ref_object_cleanup` | Deletes ref logs and snapshots the fold has covered. | R | `:1720`, end of its block |

Keys per phase:

| Phase | Old keys | Kept | Removed |
|---|---|---|---|
| `AcquireLease` | 2 | 1 | 1 |
| `ReconcileNamespaceCatalog` | 2 | 2 | 0 |
| `CheckMountLeases` | 4 | 3 | 1 |
| `PlanFold` | 17 | 14 | 3 |
| `ReadParentSeal` | 1 | 0 | 1 |
| `GroupRefObjects` | 3 | 0 | 3 |
| `LoadFoldState` | 6 | 3 | 3 |
| `ReadRefChanges` | 41 | 40 | 1 |
| `ListDeletionIntents` | 5 | 4 | 1 |
| `ReduceBlobReferences` | 34 | 27 | 7 |
| `WriteFoldSeal` | 4 | 4 | 0 |
| `DeleteScheduledBlobs` | 11 | 5 | 6 |
| `CommitRound` | 5 | 4 | 1 |
| `ReclaimUnusedGenerations` | 3 | 2 | 1 |
| `DeleteReleasedManifests` | 4 | 2 | 2 |
| `DeleteOrphanManifests` | 16 | 14 | 2 |
| `DeleteRemovedNamespaceObjects` | 7 | 3 | 4 |
| `DeleteFoldedRefObjects` | 9 | 6 | 3 |
| total | 174 | 134 | 40 |

`ReadParentSeal` and `GroupRefObjects` keep no key. Their rows still give `duration_microseconds` and `ProfileEvents`.

### C.4 `phase_metrics` keys {#c-keys}

174 old (phase, key) pairs: 134 stay, most under a new name, and 40 go.

Reasons for the 40 removals: 13 repeat a column of the `RoundFinish` row, 12 repeat a key of another phase, 8 are constants, 6 repeat an entry of `ProfileEvents` of the same row, 1 is a state of `gc/state`. A removal for a column is made only where the round column answers the phase question: this phase is the column's only producer, or the column counts the same decisions later in the attempt. A reader joins the `Phase` row with the `RoundFinish` row on (`hostname`, `disk_name`, `round_id`).

Key style: snake_case; counts are named for the entity, entity first (`namespaces_walked_unlisted`); times end in `_microseconds`; sizes end in `_bytes`; 0 or 1 values start with `is_`. A key name means the same count in every phase that has it. A key repeats no fact of its own row. A phase-local measurement stays a key when a round column cannot answer the phase question: `blob_deletes_failed` (the column also counts a failure in the merge), `is_lease_acquired` and `is_fold_deferred` (the phase row's `status` is `Ok` either way).

| # | Phase | Old key | New key | Meaning, or reason for removal |
|---|---|---|---|---|
| 1 | `AcquireLease` | `acquired` | `is_lease_acquired` | 1 when this server holds the GC lease after the phase. Kept on the phase row: its `status` is `Ok` either way |
| 2 | `AcquireLease` | `steal_allowed` | removed | repeats column `trigger`: 1 on `Scheduled`, 0 on `Manual` |
| 3 | `ReconcileNamespaceCatalog` | `deleted` | `namespace_catalog_rows_removed` | Catalog rows of fully removed namespaces removed |
| 4 | `ReconcileNamespaceCatalog` | `cancelled_creating` | `namespace_creations_cancelled` | Namespace creations cancelled because their creator can no longer finish |
| 5 | `CheckMountLeases` | `live` | `mounts_live` | Mount slots with a live lease |
| 6 | `CheckMountLeases` | `terminated` | `mounts_terminated` | Mount slots whose server said farewell |
| 7 | `CheckMountLeases` | `fenced_now` | removed | not a key: the `RoundFinish` row of the same `round_id` has it in column `mounts_fenced`, and this phase is its only producer (`CasGc.cpp:946`) |
| 8 | `CheckMountLeases` | `already_fenced` | `mounts_already_fenced` | Mount slots fenced by an earlier round |
| 9 | `PlanFold` | `changed_shards` | `namespaces_changed` | Namespaces with ref-log records above their fold cursor; the fold threshold compares this |
| 10 | `PlanFold` | `namespaces_seen` | `namespaces_listed` | Namespaces the ref listing returned records for |
| 11 | `PlanFold` | `ref_log_keys_listed` | `ref_logs_listed` | Ref-log objects in the listing |
| 12 | `PlanFold` | `ref_keys_listed` | `ref_objects_listed` | All objects in the ref listing: logs, snapshots, checkpoints |
| 13 | `PlanFold` | `row_decision_due` | `is_condemned_blob_decision_due` | 1 when a condemned blob is due for its decision, which forces a fold |
| 14 | `PlanFold` | `run_orphan_manifest_sweep` | `is_orphan_sweep_due` | 1 when this round runs a page of the orphan-manifest sweep |
| 15 | `PlanFold` | `orphan_manifest_sweep_active` | removed | state of `gc/state` (`manifest_sweep_cursor` is set), not work of the round |
| 16 | `PlanFold` | `orphan_manifest_sweep_waiting_for_clock` | `is_orphan_sweep_waiting_for_clock` | 1 when the sweep waits because the wall clock is behind the last completion time |
| 17 | `PlanFold` | `dead_life_debris` | `dead_namespace_objects_listed` | Listed objects of namespaces that are no longer in the catalog |
| 18 | `PlanFold` | `walk_plan_builds` | removed | constant 1 |
| 19 | `PlanFold` | `walk_plan_rows` | `namespaces_in_walk_plan` | Namespaces in the walk plan of the round |
| 20 | `PlanFold` | `walk_plan_dropped_parent_rows` | `parent_namespaces_dropped` | Namespaces of the previous seal that the catalog no longer has |
| 21 | `PlanFold` | `walk_plan_dropped_listed_lives` | `listed_namespaces_dropped` | Listed namespaces that the catalog does not have |
| 22 | `PlanFold` | `walk_plan_dropped_tails` | `listed_namespaces_with_logs_dropped` | Of those, namespaces that still have ref logs |
| 23 | `PlanFold` | `deferred` | `is_fold_deferred` | 1 when the round folds nothing because too little changed. Kept on the phase row: its `status` is `Ok` either way |
| 24 | `PlanFold` | `rounds_deferred_before` | `rounds_deferred_before` | Consecutive rounds deferred before this one |
| 25 | `PlanFold` | `fold_seal_reads` | removed | constant 2 |
| 26 | `ReadParentSeal` | `parent_runs` | removed | renamed duplicate of `LoadFoldState`.`parent_runs` |
| 27 | `GroupRefObjects` | `ref_keys_listed` | removed | renamed duplicate of `PlanFold`.`ref_objects_listed` |
| 28 | `GroupRefObjects` | `namespaces_seen` | removed | renamed duplicate of `ReadRefChanges`.`namespaces_scanned` |
| 29 | `GroupRefObjects` | `ref_folding_aborted` | removed | duplicate of `ReadRefChanges`.`is_ref_folding_aborted` |
| 30 | `LoadFoldState` | `seal_reads` | removed | constant 2 |
| 31 | `LoadFoldState` | `redundant_reads` | removed | constant 1 |
| 32 | `LoadFoldState` | `parent_ref_lives` | `parent_namespaces` | Namespaces recorded in the previous seal |
| 33 | `LoadFoldState` | `dropped_parent_ref_lives` | removed | duplicate of `PlanFold`.`parent_namespaces_dropped` (same `droppedParentRows`) |
| 34 | `LoadFoldState` | `parent_runs` | `parent_runs` | Run objects the previous seal uses |
| 35 | `LoadFoldState` | `parent_cleanup_evidence` | `parent_namespaces_removal_completed` | Namespaces of the previous seal whose removal is proven complete |
| 36 | `ReadRefChanges` | `logs_accounted` | `ref_logs_accounted` | Ref logs the new cursors cover |
| 37 | `ReadRefChanges` | `logs_applied` | `ref_logs_applied` | Ref logs folded; the round fails if it differs from `ref_logs_accounted` |
| 38 | `ReadRefChanges` | `deltas_emitted` | `blob_reference_changes_emitted` | Blob reference changes the attempt kept: those of records accepted whole, merged at `:3743`; 0 after a ref-fold abort, which clears them (`:3994`). Read at the end of the phase (`:4079`) |
| 39 | `ReadRefChanges` | `transactions_opened` | `ref_transactions_opened` | Ref transactions the fold started to read. A transaction whose manifest body is missing is opened and not kept |
| 40 | `ReadRefChanges` | `tables_scanned` | `namespaces_scanned` | Namespaces with ref objects in the listing |
| 41 | `ReadRefChanges` | `tables_changed` | `namespaces_folded` | Namespaces that had records to fold |
| 42 | `ReadRefChanges` | `tables_clamped` | `namespaces_clamped` | Namespaces stopped at a record whose manifest body is missing |
| 43 | `ReadRefChanges` | `tables_held` | removed | not a key: the `RoundFinish` row of the same `round_id` has it in column `namespaces_held`, filled from the same counter (`CasGc.cpp:4089`) |
| 44 | `ReadRefChanges` | `unhinted_held_walked` | `namespaces_walked_held_unlisted` | Held namespaces the listing no longer returned, walked anyway |
| 45 | `ReadRefChanges` | `tails_advanced` | `namespaces_with_new_records` | Listed namespaces whose newest record is above the cursor |
| 46 | `ReadRefChanges` | `tails_unchanged` | `namespaces_without_new_records` | Listed namespaces with nothing new |
| 47 | `ReadRefChanges` | `tails_below_cursor` | `namespaces_listed_below_cursor` | Listed namespaces whose newest record is below the cursor: a stale listing |
| 48 | `ReadRefChanges` | `frontier_namespaces` | `namespaces_in_frontier` | Namespaces the round must prove: listed, sealed or in the catalog |
| 49 | `ReadRefChanges` | `frontier_proven` | `namespaces_proven` | Of those, namespaces read to the end of their records |
| 50 | `ReadRefChanges` | `catalog_entries` | `namespace_catalog_rows` | Rows of the namespace catalog the fold read |
| 51 | `ReadRefChanges` | `catalog_proved_empty` | `is_namespace_catalog_proved_empty` | 1 when the catalog was proved to have no namespace to walk |
| 52 | `ReadRefChanges` | `unhinted_quiet_walked` | `namespaces_walked_unlisted` | Namespaces walked although the listing returned nothing for them |
| 53 | `ReadRefChanges` | `frontier_unprobed_budget` | `namespaces_not_walked_budget` | Namespaces not walked because the probe budget ran out |
| 54 | `ReadRefChanges` | `catalog_only_walked` | `namespaces_walked_catalog_only` | Namespaces walked only because the catalog names them |
| 55 | `ReadRefChanges` | `dead_precommits_skipped` | `dead_precommits_skipped` | References of unfinished builds skipped because the build is proven dead |
| 56 | `ReadRefChanges` | `absent_probes` | `ref_log_probes_absent` | Reads of a ref-log key that found nothing, including the read that ends a walk |
| 57 | `ReadRefChanges` | `epoch_crossings` | `writer_epoch_crossings` | Writer-epoch boundaries the walks crossed |
| 58 | `ReadRefChanges` | `namespace_removals` | `namespaces_removed` | Namespace removals folded |
| 59 | `ReadRefChanges` | `ref_folding_aborted` | `is_ref_folding_aborted` | 1 when a listed key belonged to no namespace and ref folding stopped for the round |
| 60 | `ReadRefChanges` | `ckpt_reads_issued` | `checkpoint_reads_issued` | Checkpoint reads the read-ahead sent |
| 61 | `ReadRefChanges` | `reflog_reads_issued` | `ref_log_reads_issued` | Ref-log reads the read-ahead sent |
| 62 | `ReadRefChanges` | `manifest_reads_issued` | `manifest_reads_issued` | Manifest reads the read-ahead sent |
| 63 | `ReadRefChanges` | `ckpt_takes` | `checkpoint_reads_used` | Checkpoints the walk consumed |
| 64 | `ReadRefChanges` | `reflog_takes` | `ref_log_reads_used` | Ref logs the walk consumed |
| 65 | `ReadRefChanges` | `manifest_takes` | `manifest_reads_used` | Manifest bodies the walk consumed |
| 66 | `ReadRefChanges` | `ckpt_awaited` | `checkpoint_reads_awaited` | Checkpoint reads the walk had to wait for |
| 67 | `ReadRefChanges` | `reflog_awaited` | `ref_log_reads_awaited` | Ref-log reads the walk had to wait for |
| 68 | `ReadRefChanges` | `manifest_awaited` | `manifest_reads_awaited` | Manifest reads the walk had to wait for |
| 69 | `ReadRefChanges` | `ckpt_wait_us` | `checkpoint_read_wait_microseconds` | Time the walk waited for checkpoint reads |
| 70 | `ReadRefChanges` | `reflog_wait_us` | `ref_log_read_wait_microseconds` | Time the walk waited for ref-log reads |
| 71 | `ReadRefChanges` | `manifest_wait_us` | `manifest_read_wait_microseconds` | Time the walk waited for manifest reads |
| 72 | `ReadRefChanges` | `ckpt_apply_us` | `checkpoint_apply_microseconds` | Time spent decoding and applying checkpoints |
| 73 | `ReadRefChanges` | `reflog_apply_us` | `ref_log_apply_microseconds` | Time spent decoding and applying ref logs |
| 74 | `ReadRefChanges` | `manifest_apply_us` | `manifest_apply_microseconds` | Time spent decoding manifests and emitting their references |
| 75 | `ReadRefChanges` | `cursor_resolves` | `cursor_next_record_lookups` | Cursors that needed a lookup of their next record |
| 76 | `ReadRefChanges` | `cursor_resolve_us` | `cursor_next_record_lookup_microseconds` | Time spent in those lookups |
| 77 | `ListDeletionIntents` | `listed` | `intents_listed` | Deletion intents in the listed page |
| 78 | `ListDeletionIntents` | `nominated` | `blobs_nominated` | Distinct blobs those intents name |
| 79 | `ListDeletionIntents` | `unparsed` | `intent_keys_invalid` | Listed keys under `blob-intents/` that do not parse as an intent key. The scratch key of the mount probe is not counted (`CAS/Gc/CasGc.cpp:4427-4433`) |
| 80 | `ListDeletionIntents` | `wrapped` | `is_pass_completed` | 1 when the page ended a full pass over the intents |
| 81 | `ListDeletionIntents` | `list_budget_keys` | removed | constant: the setting `intent_sweep_list_budget_keys` |
| 82 | `ReduceBlobReferences` | `unmatched_removes` | removed | repeats `ProfileEvents['CASBlobReferenceRemovalsUnmatched']` of the row; the event stays for alerts (Appendix A) |
| 83 | `ReduceBlobReferences` | `shards_total` | removed | constant: `gc_shards` of the pool |
| 84 | `ReduceBlobReferences` | `shards_pure_carry` | `shards_carried` | GC shards carried from the previous seal without a read |
| 85 | `ReduceBlobReferences` | `shards_reduced` | `shards_reduced` | GC shards merged and rewritten |
| 86 | `ReduceBlobReferences` | `nominations_waiting` | `intent_nominations_waiting` | Nominated blobs left for a later round because their shard was carried |
| 87 | `ReduceBlobReferences` | `read_ahead_blobs` | `read_ahead_blobs` | Blobs the read-ahead of this phase was steered to |
| 88 | `ReduceBlobReferences` | `deltas_in` | removed | duplicate of `ReadRefChanges`.`blob_reference_changes_emitted` |
| 89 | `ReduceBlobReferences` | `runs_written` | removed | renamed duplicate of `WriteFoldSeal`.`seal_runs` |
| 90 | `ReduceBlobReferences` | `condemned` | removed | not a key: the `RoundFinish` row of the same `round_id` has it in column `blobs_condemned`, and this phase is its only producer (`:2662`) |
| 91 | `ReduceBlobReferences` | `intents_confirmed` | removed | not a key: the `RoundFinish` row of the same `round_id` has it in column `blobs_scheduled_for_deletion`, counted when `DeleteScheduledBlobs` applies the same decisions (`:1235`). An attempt that fails between the two phases has 0 there: nothing was applied |
| 92 | `ReduceBlobReferences` | `spared` | removed | not a key: the `RoundFinish` row of the same `round_id` has it in column `blobs_spared`, counted when `DeleteScheduledBlobs` applies the same decisions (`:1395`), as #91 |
| 93 | `ReduceBlobReferences` | `body_deletes_decided` | `blob_deletes_decided` | Blob deletes the merge decided; `DeleteScheduledBlobs` executes them |
| 94 | `ReduceBlobReferences` | `adopted` | `intents_adopted` | Rows created for deletion intents that had no row |
| 95 | `ReduceBlobReferences` | `suppress_destructive` | `is_deletion_suppressed` | 1 when the round may delete nothing |
| 96 | `ReduceBlobReferences` | `frontier_complete` | `is_frontier_complete` | 1 when every namespace of the frontier was proven |
| 97 | `ReduceBlobReferences` | `parent_unconfirmed` | `is_parent_seal_unconfirmed` | 1 when the previous seal could not be confirmed |
| 98 | `ReduceBlobReferences` | `transactions_unapplied` | `ref_transactions_unapplied` | Folded ref transactions whose references reached no shard; non-zero fails the round |
| 99 | `ReduceBlobReferences` | `condemned_rows` | `blobs_pending_delete` | Condemned blobs in the new seal: the backlog after this round |
| 100 | `ReduceBlobReferences` | `pending_rows` | `blobs_with_confirmed_delete_intents` | Of those, blobs whose deletion intent is confirmed; the next round deletes them |
| 101 | `ReduceBlobReferences` | `candidate_head_reads_issued` | `candidate_heads_issued` | `HEAD`s the read-ahead sent for blobs that lost a reference |
| 102 | `ReduceBlobReferences` | `candidate_head_takes` | `candidate_heads_used` | Of those, `HEAD`s the merge consumed |
| 103 | `ReduceBlobReferences` | `candidate_head_awaited` | `candidate_heads_awaited` | `HEAD`s the merge had to wait for |
| 104 | `ReduceBlobReferences` | `candidate_head_unhinted` | `candidate_heads_unhinted` | `HEAD`s made inline because nothing was sent ahead |
| 105 | `ReduceBlobReferences` | `candidate_head_discarded` | `candidate_heads_discarded` | `HEAD`s sent ahead and not needed |
| 106 | `ReduceBlobReferences` | `candidate_head_wait_us` | `candidate_head_wait_microseconds` | Time the merge waited for those `HEAD`s |
| 107 | `ReduceBlobReferences` | `pending_head_reads_issued` | `pending_heads_issued` | `HEAD`s the read-ahead sent for blobs scheduled for deletion |
| 108 | `ReduceBlobReferences` | `pending_head_takes` | `pending_heads_used` | Of those, `HEAD`s the merge consumed |
| 109 | `ReduceBlobReferences` | `pending_head_awaited` | `pending_heads_awaited` | `HEAD`s the merge had to wait for |
| 110 | `ReduceBlobReferences` | `pending_head_hinted_at_settle` | `pending_heads_sent_late` | `HEAD`s sent only when the merge reached the blob |
| 111 | `ReduceBlobReferences` | `pending_head_discarded` | `pending_heads_discarded` | `HEAD`s sent ahead and not needed |
| 112 | `ReduceBlobReferences` | `pending_head_wait_us` | `pending_head_wait_microseconds` | Time the merge waited for those `HEAD`s |
| 113 | `ReduceBlobReferences` | `intent_creates_awaited` | `intent_writes_awaited` | Deletion-intent writes the merge had to wait for |
| 114 | `ReduceBlobReferences` | `intent_create_wait_us` | `intent_write_wait_microseconds` | Time the merge waited for those writes |
| 115 | `ReduceBlobReferences` | `head_discard_wait_us` | `head_discard_wait_microseconds` | Time spent waiting for discarded `HEAD`s to finish |
| 116 | `WriteFoldSeal` | `seal_bytes` | `seal_bytes` | Size of the new seal object |
| 117 | `WriteFoldSeal` | `seal_runs` | `seal_runs` | Run objects the new seal uses, written or carried |
| 118 | `WriteFoldSeal` | `seal_ref_lives` | `seal_namespaces` | Namespaces recorded in the new seal |
| 119 | `WriteFoldSeal` | `seal_cleanup_evidence` | `seal_namespaces_removal_completed` | Namespaces of the new seal whose removal is proven complete |
| 120 | `DeleteScheduledBlobs` | `jobs_scheduled` | `blob_deletes_scheduled` | Blob deletes handed to the I/O pool |
| 121 | `DeleteScheduledBlobs` | `jobs_failed` | `blob_deletes_failed` | Blob deletes of this phase that failed with a store error. Phase-local: the column of the same name also counts a failed `HEAD` in the merge (`:2711`) |
| 122 | `DeleteScheduledBlobs` | `intents_deleted` | `intents_deleted` | Deletion intents deleted |
| 123 | `DeleteScheduledBlobs` | `bodies_deleted` | removed | not a key: the `RoundFinish` row of the same `round_id` has it: `blobs_deleted` + `blobs_replaced`, every answered delete; this phase is their only producer (`:1392-1394`) |
| 124 | `DeleteScheduledBlobs` | `intents_confirmed` | removed | not a key: the `RoundFinish` row of the same `round_id` has it in column `blobs_scheduled_for_deletion`, and this phase is its only producer (`:1235`) |
| 125 | `DeleteScheduledBlobs` | `deleted` | removed | not a key: the `RoundFinish` row of the same `round_id` has it: `blobs_deleted` minus `blobs_already_absent` (`:1392`) |
| 126 | `DeleteScheduledBlobs` | `absent` | removed | not a key: the `RoundFinish` row of the same `round_id` has it in column `blobs_already_absent` (`:1393`) |
| 127 | `DeleteScheduledBlobs` | `replaced` | removed | not a key: the `RoundFinish` row of the same `round_id` has it in column `blobs_replaced` (`:1394`) |
| 128 | `DeleteScheduledBlobs` | `spared` | removed | not a key: the `RoundFinish` row of the same `round_id` has it in column `blobs_spared` (`:1395`) |
| 129 | `DeleteScheduledBlobs` | `outcome_logs_written` | `outcome_logs_written` | Outcome-log objects written, one per GC shard with decisions |
| 130 | `DeleteScheduledBlobs` | `outcome_rows_dropped` | `outcome_rows_dropped` | Decisions left out of the outcome logs because the row budget was reached |
| 131 | `CommitRound` | `generations_visited` | `generations_pruned` | Old snapshot generations the retention cursor moved past |
| 132 | `CommitRound` | `pruned_through` | `pruned_through_generation` | Highest generation fully pruned after this round |
| 133 | `CommitRound` | `generations_referenced` | `generations_referenced` | Generations whose run objects the new seal still uses |
| 134 | `CommitRound` | `round` | removed | repeats column `round` |
| 135 | `CommitRound` | `generation` | `generation` | Snapshot generation this round committed |
| 136 | `ReclaimUnusedGenerations` | `generations_reclaimed` | `generations_reclaimed` | Generations deleted because the seal stopped using them |
| 137 | `ReclaimUnusedGenerations` | `objects_reclaimed` | `objects_deleted` | Objects deleted in those generations |
| 138 | `ReclaimUnusedGenerations` | `suppressed` | removed | renamed duplicate of `ReduceBlobReferences`.`is_deletion_suppressed` |
| 139 | `DeleteReleasedManifests` | `attempted` | `manifests_planned` | Manifest bodies of removed parts queued for deletion |
| 140 | `DeleteReleasedManifests` | `accepted` | `released_manifests_deleted` | Manifest bodies of removed parts confirmed absent after their batch delete. Part of column `manifests_deleted` |
| 141 | `DeleteReleasedManifests` | `requests` | removed | repeats `ProfileEvents['CASManifestDeleteRequests']` of the row |
| 142 | `DeleteReleasedManifests` | `suppressed` | removed | renamed duplicate of `ReduceBlobReferences`.`is_deletion_suppressed` |
| 143 | `DeleteOrphanManifests` | `orphan_manifest_sweep_page_listed` | `is_page_listed` | 1 when the fold listed a page of manifests for the sweep |
| 144 | `DeleteOrphanManifests` | `orphan_manifest_sweep_completed` | `is_pass_completed` | 1 when the page ended a full pass over the manifests |
| 145 | `DeleteOrphanManifests` | `cursor_advanced` | `is_cursor_advanced` | 1 when the round committed a new sweep cursor |
| 146 | `DeleteOrphanManifests` | `list_budget_keys` | removed | constant: the setting `manifest_sweep_list_budget_keys` |
| 147 | `DeleteOrphanManifests` | `suppressed` | removed | renamed duplicate of `ReduceBlobReferences`.`is_deletion_suppressed` |
| 148 | `DeleteOrphanManifests` | `listed` | `manifests_listed` | Manifests in the page |
| 149 | `DeleteOrphanManifests` | `floor_lookups` | `build_floor_lookups` | Lookups of a server's oldest running build |
| 150 | `DeleteOrphanManifests` | `floor_reads` | `build_floor_reads` | Of those, lookups that read a mount slot |
| 151 | `DeleteOrphanManifests` | `deleted` | `orphan_manifests_deleted` | Orphan manifest bodies this phase removed. Part of column `manifests_deleted` |
| 152 | `DeleteOrphanManifests` | `skipped` | `orphan_manifests_already_absent` | Nominated manifests found absent at their delete. Part of column `manifests_deleted` |
| 153 | `DeleteOrphanManifests` | `undecodable` | `manifests_undecodable` | Listed manifest keys or bodies that could not be decoded |
| 154 | `DeleteOrphanManifests` | `retained_no_coverage` | `manifests_retained_no_coverage` | Kept: the fold has not covered their namespace |
| 155 | `DeleteOrphanManifests` | `retained_hold` | `manifests_retained_hold` | Kept: their namespace is held |
| 156 | `DeleteOrphanManifests` | `retained_unconsumed_seal` | `manifests_retained_unfolded_epoch` | Kept: a later writer epoch is not folded yet |
| 157 | `DeleteOrphanManifests` | `retained_tail_removal` | `manifests_retained_namespace_removing` | Kept: the namespace is being removed |
| 158 | `DeleteOrphanManifests` | `retained_work_budget` | `manifests_retained_work_budget` | Kept: the work budget of the round ran out |
| 159 | `DeleteRemovedNamespaceObjects` | `evidence_rows` | removed | renamed duplicate of `WriteFoldSeal`.`seal_namespaces_removal_completed` (0 on a deferred round) |
| 160 | `DeleteRemovedNamespaceObjects` | `janitor_pages` | removed | repeats `ProfileEvents['CASRefListRequests']` of the row |
| 161 | `DeleteRemovedNamespaceObjects` | `janitor_keys` | `objects_listed` | Objects of removed namespaces the pass examined |
| 162 | `DeleteRemovedNamespaceObjects` | `janitor_deleted` | `objects_deleted` | Objects of removed namespaces deleted |
| 163 | `DeleteRemovedNamespaceObjects` | `leaked` | removed | repeats `ProfileEvents['CASNamespaceObjectsLeaked']` of the row |
| 164 | `DeleteRemovedNamespaceObjects` | `delete_requests` | removed | repeats `ProfileEvents['CASRefDeleteRequests']` of the row |
| 165 | `DeleteRemovedNamespaceObjects` | `budget_exhausted` | `is_time_budget_exhausted` | 1 when the 20 s budget of the phase ended the pass with pages left |
| 166 | `DeleteFoldedRefObjects` | `suppressed` | removed | renamed duplicate of `ReduceBlobReferences`.`is_deletion_suppressed` |
| 167 | `DeleteFoldedRefObjects` | `trim_enabled` | removed | constant 1 outside tests |
| 168 | `DeleteFoldedRefObjects` | `namespaces_planned` | `namespaces_planned` | Namespaces the pass considered |
| 169 | `DeleteFoldedRefObjects` | `objects_planned` | `ref_objects_planned` | Old ref logs and snapshots planned for deletion |
| 170 | `DeleteFoldedRefObjects` | `objects_deleted` | `ref_objects_deleted` | Old ref logs and snapshots deleted or found absent |
| 171 | `DeleteFoldedRefObjects` | `namespaces_skipped` | `namespaces_skipped` | Namespaces skipped because their catalog row changed after planning |
| 172 | `DeleteFoldedRefObjects` | `stopped_lease_moved` | `is_stopped_lease_lost` | 1 when the pass stopped because another server took the GC lease |
| 173 | `DeleteFoldedRefObjects` | `stopped_authority_unverified` | removed | repeats `ProfileEvents['CASRefCleanupAuthorityUnverified']` of the row, which is 1 when the pass stopped because the catalog or `gc/state` could not be read; the event stays for alerts (Appendix A) |
| 174 | `DeleteFoldedRefObjects` | `chunks_under_catalog_change` | `chunks_under_catalog_change` | Delete chunks sent while the catalog differed from the one the fold read |

New keys, for facts that leave `system.events` or feed the pool statistics:

| Phase | New key | Meaning | Replaces |
|---|---|---|---|
| `PlanFold` | `namespaces_stuck_removing` | Namespaces in removal for longer than the diagnostic threshold | `CASGCStuckRemovals`; source of `CASNamespacesStuckRemoving` |
| `ReadRefChanges` | `ref_transactions_accepted` | Ref transactions whose changes the round kept. `ref_transactions_opened` minus this is the number dropped for a missing manifest body | none; the per-life manifest sums count only these (Appendix D.5) |
| `ReadRefChanges` | `manifests_activated` | Manifests whose references the kept transactions added | none |
| `ReadRefChanges` | `manifests_released` | Manifests whose references the kept transactions removed | none |
| `ReduceBlobReferences` | `intents_created` | Deletion intents this round wrote | `CASGCIntentCreated` |
| `ReduceBlobReferences` | `intents_found_existing` | Deletion intents found already written | `CASGCIntentConfirmedExisting` |
| `ReduceBlobReferences` | `intents_unconfirmed` | Deletion-intent writes that could not be confirmed; retried next round | `CASGCIntentUnconfirmedCarry` |
| `ReduceBlobReferences` | `intents_retained_for_referenced_blobs` | Intents left in place when their blob was referenced again | `CASGCIntentLeftOnSpare` |
| `ReduceBlobReferences` | `blobs_pending_delete_bytes` | Stored bytes of the condemned blobs in the new seal, over all GC shards: counted for a reduced shard, copied from the parent statistics for a carried one (D.4). Absent while any shard has no known value. Same population as `blobs_pending_delete` | none; source of `CASBlobsPendingDeleteBytes` |
| `WriteFoldSeal` | `namespace_lives_not_folded_from_start` | Namespace lives of the catalog cut whose owned count is unknown: found already in progress, or after a discontinuity (D.4) | none; one cause of `CASNamespacesWithoutStatistics` |
| `WriteFoldSeal` | `namespace_lives_with_unread_manifest_bodies` | Namespace lives of the cut with a known count and unknown byte sums: a transition whose manifest body was not read (D.5) | none; the other cause of `CASNamespacesWithoutStatistics` |

The table then has 145 keys in 16 phases. The two `WriteFoldSeal` keys sum to `CASNamespacesWithoutStatistics`; the identities of those lives are the lives that have no line or no byte fields in the statistics object (`cas-inspect`, D.4).

### C.5 Five questions about a round {#c-questions}

| Question | Columns and keys that answer it | Gap |
|---|---|---|
| Why was it slow? | `duration_microseconds` of each `Phase` row. `ReadRefChanges`: `checkpoint_read_wait_microseconds`, `ref_log_read_wait_microseconds`, `manifest_read_wait_microseconds` (store latency), `*_apply_microseconds` (CPU), `cursor_next_record_lookup_microseconds`, `ref_logs_applied`, `blob_reference_changes_emitted` (volume). `ReduceBlobReferences`: `candidate_head_wait_microseconds`, `pending_head_wait_microseconds`, `intent_write_wait_microseconds`, `head_discard_wait_microseconds`, `shards_reduced`. `DeleteScheduledBlobs`: `blob_deletes_scheduled`. `DeleteFoldedRefObjects`: `ref_objects_planned`, `ref_objects_deleted`. `DeleteRemovedNamespaceObjects`: `is_time_budget_exhausted`. | Time between phases has no row (CAS-134 asks for it). |
| Why did it delete nothing? | `status` (`Deferred`, `NotLeader`). `AcquireLease`: `is_lease_acquired`. `PlanFold`: `is_fold_deferred`, `namespaces_changed`, `is_condemned_blob_decision_due`, `rounds_deferred_before`. `ReduceBlobReferences`: `is_deletion_suppressed`, `is_frontier_complete`, `is_parent_seal_unconfirmed`, `blob_deletes_decided`. Column `namespaces_held`. `ReadRefChanges`: `namespaces_in_frontier` against `namespaces_proven`, `namespaces_not_walked_budget`, `is_namespace_catalog_proved_empty`, `is_ref_folding_aborted`. `DeleteOrphanManifests`: the five `manifests_retained_*` keys. | A stop request during `ReadRefChanges` suppresses the round and is named only by a server log line. |
| How far behind is it? | `ReduceBlobReferences`: `blobs_pending_delete`, `blobs_with_confirmed_delete_intents`, `blobs_pending_delete_bytes`. `PlanFold`: `ref_logs_listed`, `namespaces_changed`. `ReadRefChanges`: `namespaces_with_new_records`, `namespaces_in_frontier` minus `namespaces_proven`. `DeleteFoldedRefObjects`: `ref_objects_planned` minus `ref_objects_deleted`. | Age of the oldest condemned blob is known in rounds only (Appendix D.3). |
| What did it cost in requests? | `ProfileEvents` of the `RoundFinish` row and of each phase row: the request cells (`CASRefListRequests`, `CASRefGetRequests`, `CASManifestGetRequests`, `CASBlobHeadRequests`, `CASIntentPutRequests`, `CASBlobDeleteRequests`, `CASGCStatePutRequests`, `CASServerRootGetRequests`, ...), on every backend; on S3 also `S3ListObjects`, `S3GetObject`, `S3HeadObject`, `S3PutObject`, `S3DeleteObjects`. Keys `*_reads_issued`, `candidate_heads_issued`, `pending_heads_issued` for the read-ahead share. | Outcomes per phase (misses, conflicts) are not in the row: the family is per server. |
| What is it held on? | Column `namespaces_held`. `NamespaceFoldHold` rows of `system.cas_log` with the same `round_id`: `namespace`, `ref_log_id`, `manifest_id`, `attempts`, `reason`. `ReadRefChanges`: `namespaces_clamped`, `namespaces_walked_held_unlisted`. `PlanFold`: `namespaces_stuck_removing`. | none |

The request question had a gap in the first draft: the split by kind of object left the row. The request cells close it.

## Appendix D: `system.cas_gc` and pool statistics {#appendix-d}

### D.1 `phase_done` and `phase_total` per phase {#d-progress}

Cites are in `CAS/Gc/CasGc.cpp`. A phase that is one or two requests reports nothing: `phase_elapsed_microseconds` is the whole signal. `phase_total` is `NULL` when the work is not known in advance and 0 only for a phase that knows it has nothing to do (R3.10).

| Phase | `phase_done` | `phase_total` | Source |
|---|---|---|---|
| `AcquireLease` | not reported | | one conditional write of `gc/state` (`:856-860`) |
| `ReconcileNamespaceCatalog` | catalog rows removed plus namespace creations cancelled | `NULL`: the phase learns its work as it reads the catalog | `completed_erases`, `cancelled_creating` of `CatalogLifecycleReconciler`; the round gets them at exit (`:6375`), see D.6 |
| `CheckMountLeases` | not reported | | one `LIST` and one `GET` per mount slot; `computeHeartbeatFloor` returns its counts at the end (`:944`) |
| `PlanFold` | `LIST` pages of the ref listing | `NULL`: the listing has no known end | the page hook of `enumerateRefPrefix` (`:5405`, `:5412`) |
| `ReadParentSeal` | not reported | | one `GET` (`:1111-1114`) |
| `GroupRefObjects` | not reported | | regrouping of the listing in memory (`:2441`, `:2506-2512`) |
| `LoadFoldState` | not reported | | two `GET`s (`:2532`, `:2816-2822`) |
| `ReadRefChanges` | namespaces whose reading ended | namespaces planned | `finished` and `intakes.size()` of `logProgress` (`:3469-3483`), which logs the same pair today |
| `ListDeletionIntents` | not reported | | one `LIST` page (`:4420-4444`) |
| `ReduceBlobReferences` | GC shards finished, carried or reduced | `gc_shards` | the shard loop (`:4623`), `shards_pure_carry` (`:4726`) |
| `WriteFoldSeal` | not reported | | one `PUT` (`:4821-4830`) |
| `DeleteScheduledBlobs` | blob deletes answered: removed, already absent, replaced | blob deletes decided; 0 in a round that deletes nothing | `report.bodies_deleted` (`:715`), which advances when a batch of delete jobs has returned (`:799-836`), not per request; total: `merge.body_deletes` summed over shards (`:4735`) |
| `CommitRound` | generations pruned | min(prune floor minus `snap_pruned_through`, 64) | `pruned` in the loop of `pruneSupersededGenerations` (`:5187-5189`), capped by `kMaxPrunePerRound` (`:5169`) |
| `ReclaimUnusedGenerations` | objects deleted | `NULL` | `objects_reclaimed` (`:1510`, `:1563`) |
| `DeleteReleasedManifests` | manifests whose batch delete returned | manifests queued | the flush at `:1602-1612`; total `mf_cleanup_now.size()` |
| `DeleteOrphanManifests` | nominated manifests processed | nominated manifests | the loop over `sweep.nominations` (`:1659`) |
| `DeleteRemovedNamespaceObjects` | objects examined | `NULL`: bounded by time, 20 s (`kJanitorBudgetMs`, `:111`) | `janitor_result.keys` (`:503`) |
| `DeleteFoldedRefObjects` | namespaces finished | namespaces to clean | total `folded.ref_tables.size()` (`:1727`). Objects are the better unit but have no total: the plan is built one namespace at a time inside `cleanupRefObjects` (`:4902`). |

Eleven phases report, seven do not. Seven of the eleven have a total. No overall percentage.

### D.2 The state struct behind `system.cas_gc` {#d-columns}

`H` = `CAS/Gc/CasGcScheduler.h`, `C` = `CAS/Gc/CasGcScheduler.cpp`, `G` = `CAS/Gc/CasGc.cpp`, `T` = `CAS/Gc/CasGcPhaseTimer.h`.

**One struct, `GcLiveState`, member of `CasGcScheduler`.** It lives as long as the scheduler. Lock: one `std::mutex` in the struct, held for assignments and for one copy of the struct by the reader; no I/O, no logging and no allocation of unbounded size under it. Reading `system.cas_gc` copies the struct under the lock, then formats the row without it.

| Field | Column | Writer | Where it writes | Today |
|---|---|---|---|---|
| `disk_name`, `server_root_id`, `gc_id` | same | constructor | set once, read without the lock | `H:229`, `C:235`, `C:236` |
| `last_check_time` | same | scheduler loop; `runOneRoundNow` | after the wait returns (`C:405`); at `C:372` | none |
| `next_round_time` | same | scheduler loop | before the wait (`C:399-401`): now plus `interval`, or now when `round_requested` | `interval` (`H:225`), `round_requested` (`H:248`) |
| `round_id`, `trigger`, `query_id`, `round_start_time` | same, and `round_elapsed_microseconds` (now minus `round_start_time`, at read time) | `runRoundLogged` | after the id is minted and before the `RoundStart` row (`C:228-238`); cleared in the scope exit that clears `round_in_flight` (`C:209`) | locals of `runRoundLogged` |
| `round_group` | `ProfileEvents` | `runRoundLogged` | set with `round_id`; reset in the same scope exit | none: the round uses a thread-local `ProfileEventsScope` (`C:267-269`) |
| `round` | same | the round, through the phase report | when `AcquireLease` ends: the target round `new_round` is known at `G:879` | local `new_round` |
| `phase`, `phase_start_time` | `phase`, `phase_elapsed_microseconds` | `GcPhaseTimer` | constructor (`T:39`): one assignment of a fresh phase record, which is the reset of `phase_done`, `phase_total` and the live keys. End of the phase (`T:52`, or the catch boundary of C.3): `phase` = `None` | none: the timer reports only at its end |
| `phase_done`, `phase_total`, live keys | same, `phase_metrics` | the phase, through `GcPhaseTimer::publish` | at the update points of D.6 | plain locals of the round thread |
| `last_round_status`, `last_round_duration_microseconds`, `last_round_end_time`, `last_error_code`, `last_error` | same | `runRoundLogged` | where the `RoundFinish` record is complete: `C:335-343` and `C:348-365` | the `fin` record, passed only to the logger |
| `last_success_time` | same | `runRoundLogged` | `C:330-333`, a wall-clock stamp next to `last_success_ms` | `last_success_ms` (`H:275`), a steady clock |
| `deferred_rounds` | same | `runRoundLogged` | after the round returns: plus one when `rep.deferred` (`C:336`), 0 when the round folded | `Gc::rounds_since_last_fold_` (`CAS/Gc/CasGc.h:1141`), leader-local |
| `leader_gc_id` | same | the round, in `acquireOrRenewLease` | each time `gc/state` is read: `current.lease.owner` (`G:6180-6245`) | `last_seen_owner`, private to `Gc` |
| `leader_last_progress_time` | same | the round, in `acquireOrRenewLease` | see below | none |
| `statistics` | `leader_server_root_id`, `blobs_pending_delete`, `blobs_pending_delete_bytes`, `namespaces_held` | leader: after its commit (`G:1479`); follower: after it reads the adopted statistics object (D.4) | one swap of a `std::shared_ptr<const PoolStatistics>`; while the pointer is empty the four columns are `NULL` (`leader_server_root_id` empty) | `RoundReport::pending_condemned` on the leader only |

Not in the struct: `state` and `is_leader`. They are computed at read time from `scheduler_state` (`H:247`), `round_in_flight` (`H:256`, set at `C:208`) and `i_am_leader` (`H:251`, written at `C:377`, `C:389`), which exist.

`state`, by the first row that matches:

| # | Condition | `state` |
|---|---|---|
| 1 | the disk has no scheduler (`cas_gc_enabled = 0`; `gcHealth` returns no value) | `Disabled`. The table storage makes the row; no struct exists. |
| 2 | `round_in_flight` | `Running`, also for a `SYSTEM CAS GC RUN` on a stopped scheduler |
| 3 | `scheduler_state` is `Stopped` | `Stopped` |
| 4 | `i_am_leader` | `Idle` |
| 5 | otherwise, including the time before the first tick | `Follower`; `last_check_time` is `NULL` before the first tick |

**Lifetime of the round thread group.**

- `runRoundLogged` creates the group with `ThreadGroup::createForBackgroundOperation` (`src/Interpreters/ThreadStatusExt.cpp:289`), as a child of the query's group for a manual round, and attaches the round thread to it for the round.
- The struct holds a `ThreadGroupPtr` (a shared pointer). It is set and reset under the lock.
- A reader copies the pointer under the lock, releases the lock, then reads the group's counters. The copy keeps the group alive if the round ends meanwhile. The counters are atomics (`getPartiallyAtomicSnapshot`, as `T:43` uses).
- GC pool jobs attach with `ThreadGroupSwitcher` and hold their own reference, so a job that outlives the round does not touch a dead group.
- This replaces the pointer to a local `ProfileEventsScope` that the first draft proposed.

**`leader_last_progress_time`.**

- A scheduled tick already reads `gc/state` and `gc/hb` inside `acquireOrRenewLease` (`G:6180`, `G:6228`) and computes `incumbent_renewed` and `hb_alive` (`G:6240-6245`).
- The stamp is set when this server has an earlier observation and, since that observation, the lease tuple moved under the same owner, or the heartbeat moved **and its owner equals the lease owner** (`hb.owner == current.lease.owner`).
- The steal logic keeps its own rule, which accepts a heartbeat under any owner (`G:6229-6239`). The column does not: a pulse of a deposed leader is not progress of `leader_gc_id`.
- `NULL` until the second tick, and reset to `NULL` when the observed owner changes: progress of one leader is not progress of the next. Resolution is this server's tick (`interval`). The stamp is this server's clock.
- A manual `SYSTEM CAS GC RUN` may set the stamp but must not touch `last_seen_*` (`G:6246-6262`).

**`leader_server_root_id`.** The lease holds a random id of the scheduler (`GcLease::owner`, `CAS/Formats/CasGcStateFormat.h:15-19`), not a server root. The adopted statistics object holds both `gc_id` and `server_root_id` of its writer (D.4). The column shows that `server_root_id` when the object's `gc_id` equals `leader_gc_id`, and is empty otherwise: just after a leader change, or when the generation has no statistics.

### D.3 Asynchronous metrics {#d-metrics}

Shape: one key-value metric per row, keyed by `disk`, as `DiskTotal` is published (`src/Interpreters/ServerAsynchronousMetrics.cpp:431-433`). The key label is `disk`; the key is the base CAS disk, so a cache disk over a CAS disk adds no second key (CAS-304).

"Absent" means the disk has no key in the map. `system.asynchronous_metrics` has no `NULL`, and a value that is not known to be right is not published (D1). A metric with no key is not published at all.

Scope: `pool` values come from the adopted statistics object (D.4) and describe what GC accounts for at the adopted cursors; `server` values come from this server's scheduler; `fsck` values come from the last SQL `SYSTEM CAS FSCK` this server ran, kept in memory until restart. The offline `cas-fsck` publishes no metric.

**Round-derived values.** What a round already lists, reads and seals.

| Metric | Unit | Scope | Source | Absent when |
|---|---|---|---|---|
| `CASNamespacesLive`, `CASNamespacesCreating`, `CASNamespacesRemoving` | namespaces | pool | the catalog the fold read | no statistics for the adopted generation |
| `CASNamespacesStuckRemoving` | namespaces | pool | key `namespaces_stuck_removing` of `PlanFold`: in removal for longer than the diagnostic threshold | no statistics |
| `CASNamespacesHeld` | namespaces | pool | column `namespaces_held` | no statistics |
| `CASServerRootsLive`, `CASServerRootsFenced` | server roots | pool | keys `mounts_live`, `mounts_already_fenced` plus `mounts_fenced` of `CheckMountLeases` | no statistics |
| `CASRefLogObjects` | objects | pool | key `ref_logs_listed` of `PlanFold`: ref logs not yet trimmed | no statistics |
| `CASBlobsPendingDelete` | blobs | pool | `condemned_total` of the seal, summed over GC shards | no statistics |
| `CASBlobsPendingDeleteBytes` | stored bytes | pool | sum of the shard lines of the statistics object: counted when a shard is reduced, copied from the parent object when it is carried (D.4); key `blobs_pending_delete_bytes` of `ReduceBlobReferences` | no statistics, or a GC shard has no count |
| `CASOldestUnconfirmedDeleteAgeRounds` | GC rounds | pool | `round` minus the smallest `oldest_nonpending_condemn_round` of the seal | no statistics, or no condemned blob without a confirmed intent |
| `CASGCSealAndRunsBytes` | stored bytes | pool | D.7: the seal and the runs of the adopted generation, nothing else under `gc/` | no statistics, or a GC shard has no run size |
| `CASPoolStatisticsGeneration` | generation number | pool | generation of the statistics object this server publishes | no statistics |
| `CASPoolStatisticsAgeSeconds` | seconds | pool | now minus the write time in the object; not below 0 | no statistics |
| `CASGCIsLeader` | 0 or 1 | server | `i_am_leader` | GC disabled on the disk |
| `CASGCLastRoundSuccessful` | 0 or 1 | server | 1 when the last finished attempt of this server ended `Ok` or `Deferred`; 0 for `Aborted`, `Cancelled`, `Failed`. `NotLeader` does not change it. A successful round can still raise the four alert counters of Appendix A, which this metric does not reflect. | no attempt finished as leader on this server |
| `CASGCLastRoundDurationSeconds` | seconds | server | `last_round_duration_microseconds`: the whole attempt, commit and cleanup included. No pool-wide duration exists: the statistics object is written before the deletes, the commit and the cleanup | no attempt finished on this server |
| `CASGCLastSuccessAgeSeconds` | seconds | server | `last_success_time` | no success since start (rule of CAS-1.1) |
| `CASNamespacesRefLogBlocked` | namespaces | server | ref logs of this server that refuse writes after an append with an unknown outcome | never: 0 is known |

**Reducer-derived counts.** The reducer's final state per GC shard.

| Metric | Unit | Source | Absent when |
|---|---|---|---|
| `CASBlobsReferenced` | blobs | one per blob key with a positive degree after ordinary changes and orphan retirements | no statistics, or a GC shard is unknown |
| `CASBlobReferences` | references | surviving references | same |
| `CASDeduplicationRatio` | ratio | `CASBlobReferences` / `CASBlobsReferenced` | either input absent, or 0 blobs |

**Per-life manifest sums, published as pool sums.** D.5. The names say "owned": the population is the manifests owned by a committed ref or by an unfinished part at each life's adopted cursor. The owned count and the byte sums have separate validity.

| Metric | Unit | Absent when |
|---|---|---|
| `CASManifestsOwned` | manifests | any life of the round's catalog cut has an unknown owned count |
| `CASManifestsOwnedBytes` | stored bytes of the manifest bodies | any life of the cut has unknown byte sums |
| `CASOwnedPayloadBytes` | payload bytes of all files of those manifests, blob and inline | same |
| `CASOwnedInlinePayloadBytes` | payload bytes of the files stored inside those manifests | same |
| `CASNamespacesWithoutStatistics` | namespace lives of the cut with unknown byte sums; by cause in the keys `namespace_lives_not_folded_from_start` and `namespace_lives_with_unread_manifest_bodies` of `WriteFoldSeal` | no statistics. 0 exactly when the three byte sums are published |

**The last `fsck`.** Exact presence in the store, debris included. Never mixed with the values above: another population at another cut.

| Metric | `fsck` field of Appendix E.4 |
|---|---|
| `CASFsckObjectsReachable`, `CASFsckObjectsMissing`, `CASFsckObjectsUnreachable` | `objects_reachable`, `objects_missing`, `objects_unreachable` |
| `CASFsckBlobsUnreachablePendingDelete`, `CASFsckBlobsUnreachableAwaitingGC`, `CASFsckBlobsUnreachableUnaccounted` | `blobs_unreachable_pending_delete`, `blobs_unreachable_awaiting_gc`, `blobs_unreachable_unaccounted` |
| `CASFsckBlobsReachable`, `CASFsckBlobReferencesReachable` | `blobs_reachable`, `blob_references_reachable` |
| `CASFsckReachablePayloadBytes`, `CASFsckListedStoredBytes` | `reachable_payload_bytes`, `listed_stored_bytes` |
| `CASFsckIntents`, `CASFsckLegacyMarkers` | `intents`, `legacy_markers` |
| `CASFsckNamespaceObjectsPendingCleanup`, `CASFsckNamespaceObjectsPendingCleanupBytes` | `namespace_objects_pending_cleanup`, `namespace_objects_pending_cleanup_bytes` |
| `CASFsckIsComplete` | `is_complete` |
| `CASFsckAgeSeconds` | now minus the end time of that run |

- Name rule: `CASFsck` plus the field name of E.4 in PascalCase. The field name is the `fsck` name, not a statistic's name, so R4.5 holds: `CASFsckBlobsReachable` and `CASBlobsReferenced` are two populations and two names.
- A field that is `NULL` in the run (its check did not run) has no key.
- **Where the result is kept: in the memory of the server that ran the SQL `SYSTEM CAS FSCK`, until that server restarts** (`src/Interpreters/InterpreterSystemQuery.cpp:2747`), next to the scheduler state of the disk. Only that server publishes the metrics, until it restarts. Other servers have no key. Nothing better exists without a store write: a pool-wide copy would be a new object written by a diagnostic statement.
- The offline `cas-fsck` publishes nothing. It runs in `clickhouse-disks` on a disk it requires to be read-only (`programs/disks/CommandFsck.cpp:82-85`), so it cannot write, and no server sees its result. Its output is the JSON line of Appendix E.
- `SYSTEM CAS FSCK` runs the summary scan only, so the counts of the detail-only checks are absent.
- All absent when this server has run no `fsck` since it started.

Counts: 19 round-derived names (14 `pool`, 5 `server`), 3 reducer-derived, 5 for the manifest sums, 16 from `fsck`: 43 names.

**In no metric of GC.** Objects that no ref ever named: bodies of failed writes, unadopted GC attempts, staged uploads, legacy markers, anything written outside the protocol. GC's values describe what its adopted state accounts for. Only `fsck` counts what is present, so only the `CASFsck*` metrics see debris.

**Not in version 1.** Payload bytes of distinct referenced blobs, and so deduplication in bytes (when built: owned payload minus inline payload minus distinct blob payload). Per server and per query the effect is visible from `CASBlobsWrittenBytes` and `CASBlobsReusedBytes`. No stored bytes of blobs, ref objects or intents are derived: the spec lists only the stored bytes of GC's own state (D.7).

The four existing metrics:

| Old | New | Change |
|---|---|---|
| `CASGCIsLeader_<disk>` | `CASGCIsLeader` | shape only |
| `CASGCPendingReclaim_<disk>` | `CASBlobsPendingDelete` | shape and source: the adopted seal through the statistics object, not a process-local difference that resets on restart (CAS-1.3) |
| `CASGCLastSuccessAgeSeconds_<disk>` | `CASGCLastSuccessAgeSeconds` | shape only |
| `CASGCWedgedNamespaces_<disk>` | `CASNamespacesRefLogBlocked` | shape and name: it counts namespaces, it is not a GC fact, and "wedged" is internal (as `CASRefLogWritesBlocked`) |

Reading pool metrics across servers:

- Each server publishes the statistics of the generation it last read. Two servers can be one generation apart for up to a minute.
- **Do not aggregate with `max`, `min`, `sum` or `avg`.** After GC deletes, `max` picks the older, larger value. A sum multiplies the value by the number of servers.
- Take the values of one server: the one with the largest `CASPoolStatisticsGeneration`, or the one with `CASGCIsLeader` = 1.
- A `server` metric is aggregated like any per-server metric. A `fsck` metric exists on one server only.

**Age of the oldest condemned blob has no time source.** The seal holds `oldest_nonpending_condemn_round` per GC shard (`CAS/Formats/CasFoldSealFormat.h:174-180`): a round number, and only for blobs without a confirmed intent. `gc/state` stores no time for a round. So the metric is in rounds and its name says `Unconfirmed`.

### D.4 The statistics object {#d-stats-object}

An immutable object per GC generation **and attempt**, written before the fold seal that names it, adopted with that seal by the round's replacement of `gc/state`. The population, the covered cursors and the statistics advance together through the same adopted seal.

**Key.** Next to the seal, among the attempt's artifacts (`gcGenAttemptPrefix`, `foldSealKey`, `CAS/Formats/CasLayout.h:398-407`):

```
<prefix>/gc/gen/<generation>/attempt/<attempt>/fold_seal      (exists)
<prefix>/gc/gen/<generation>/attempt/<attempt>/fold_stats     (new: Layout::foldStatsKey)
```

- `generation` is `snap_generation + 1` of the round; `attempt` is the leader's `lease.seq`, fresh for every round (`CAS/Gc/CasGc.cpp:2774-2780`). Two leaders can produce the same next generation; they cannot produce the same attempt. A losing attempt's object is unreachable: no adopted seal names it.
- The publication boundary is the conditional replacement of `gc/state` (`CasGc.cpp:1456-1471`), not the write of the object or of the seal.
- The key classifies as `GCState`.

**The key in the seal.** One new plain key on the meta line of the seal, next to `generation` and `parent_generation`:

| Key | Value | Absent |
|---|---|---|
| `stats_checksum` | 128-bit checksum of the head section of the statistics object, 32 hex characters, the form of `RunRef::checksum` (`CasFoldSealFormat.h:25-32`) | the generation has no statistics |

- A reader that does not know the key skips it: the meta-line loop calls `skipUnknown` for any other key (`CAS/Formats/CasFoldSealFormat.cpp:385-389`), and `skipUnknown` refuses only a key that starts with `!` (`CAS/Formats/CasTextFormat.cpp:315-324`).
- The same lines are in `altinity/antalya-26.6` at `7f385829bd3a` (2026-11-24, read from the local remote-tracking ref): `CasFoldSealFormat.cpp:385-389`, `CasTextFormat.cpp:315-323`. So a 26.6 server reads a seal with the key.
- **Constraint from the seal's write path.** The seal is a deterministic artifact: `putDeterministicArtifact` fails the round with `CORRUPTED_DATA` when the key holds other bytes (`CAS/Gc/CasBlobInDegree.cpp:461-483`; `CasGc.cpp:4777-4782`). The statistics object holds wall-clock values, so its checksum is not a function of the fold inputs. This is safe because the seal body is encoded once per round attempt (`CasGc.cpp:4823`) and a regular round never reuses an attempt id. The statistics object must be written, and its checksum taken, before `encodeFoldSeal` (the write site is `CasGc.cpp:4822-4830`); it is written with `create`, not with `putDeterministicArtifact`.
- **Writing the statistics object is part of the fold.** A failed write fails the round attempt, as a failed seal write does; the next attempt retries. No seal of a current binary is without the key.

**Format.** A new format id `cas_fold_stats`: text family `Control`, never compressed. 64-bit values are strings, as in `gc/state`. Every key is a plain key: nothing in the object guards a decision. Two sections:

| Section | Lines | Read by |
|---|---|---|
| head | header line, pool line, one line per GC shard, a line `{"head_end":<shard lines>}` | every server |
| lives | one line per namespace life with known sums, a trailer `{"n":<life lines>}` | a leader that takes over |

- `stats_checksum` in the seal covers the head. The pool line holds `lives_checksum`, which covers the lives section. A follower reads the head with a streamed read that stops at `head_end`; it never downloads the life lines.

Its own limits, in the format registry (`CAS/Formats/CasFormat.cpp:150-170`):

| Limit | Value | Reason |
|---|---|---|
| line | 4 KiB | the pool line is the longest: under 1 KiB |
| object | 256 MiB | the cap of the seal's format (`CasFormat.cpp:162`), set on its own: the encoder checks the encoded size and fails the round attempt with `LIMIT_EXCEEDED`, as an oversized seal does (`CAS/Formats/CasFoldSealFormat.cpp:214-222`). At about 220 bytes per life line, the cap is reached near 1.2 million namespace lives of known sums. Whether a pool that `checkFoldSealReservation` admits can reach it was not established. |
| GC shards | no limit of its own | a shard line is at most 250 bytes: 250 KiB of head for 1024 shards. `gc_shards` has no upper bound today (`CAS/ContentAddressedSettings.cpp:67`, `:272`). |

Pool line:

| Field | Meaning | Left out when |
|---|---|---|
| `generation`, `attempt` | identity; equal to the key | never |
| `has_parent` | 1 when this object continues the statistics of the parent generation | never: 0 marks the start of a chain |
| `round` | GC round the generation commits | never |
| `written_at_ms` | Unix time of the write, milliseconds, the leader's clock | never |
| `gc_id`, `server_root_id` | the writer | never |
| `gc_shards` | number of shard lines | never |
| `namespaces_live`, `namespaces_creating`, `namespaces_removing`, `namespaces_stuck_removing`, `namespaces_held` | from the catalog and the reading of this round | never |
| `server_roots_live`, `server_roots_fenced` | from `CheckMountLeases` | never |
| `ref_logs` | from the ref listing of `PlanFold` | never |
| `seal_bytes` | encoded size of the seal of this attempt | never. The seal holds `stats_checksum` of this object, so the size is taken from an encoding of the seal with a fixed-width placeholder of 32 characters in that key; the encoder asserts that the final seal has the same size |
| `lives_known`, `lives_unknown` | namespace lives of the round's catalog cut (`Live` and `Removing`) with known and with unknown byte sums | never |
| `manifests_owned` | pool sum of the owned counts | a life of the cut has no known count |
| `manifests_owned_bytes`, `owned_payload_bytes`, `owned_inline_payload_bytes` | pool byte sums over the lives | `lives_unknown` > 0 |
| `lives_checksum` | checksum of the lives section | the section has no life line |

Shard line. Each group is known, zero or unknown on its own:

| Field | Meaning | Left out when |
|---|---|---|
| `shard` | GC shard number | never |
| `blobs_referenced`, `blob_references` | reducer counts of the shard | unknown |
| `blobs_pending_delete`, `blobs_with_confirmed_delete_intents` | `condemned_total`, `pending_total` of the seal summary | never: the seal has them for every shard (`CasFoldSealFormat.h:169-180`) |
| `blobs_pending_delete_bytes` | stored bytes of the condemned blobs of the shard | unknown |
| `run_bytes` | encoded size of the run object the seal uses for the shard | unknown |
| `oldest_unconfirmed_condemn_round` | `oldest_nonpending_condemn_round` of the seal summary | no such blob |

**Known, unknown and zero, per GC shard.**

| The round | Counts of the shard |
|---|---|
| reduced the shard | counted now, from the reducer's final state; written, also when they are 0 |
| carried the shard on a pool that has no adopted seal yet (the zero baseline of `CasGc.cpp:4225-4230`) | written as 0: a proven zero |
| carried a shard that has no parent run and an empty condemned summary in the parent seal (`CasGc.cpp:4183-4185`, `:4214-4218`) | written as 0: no run means no reference and no condemned row. Holds also on a pool that predates the change |
| carried the shard, and the parent statistics have its counts | the parent's values, copied; a pure carry reads no run (`CasGc.cpp:4627-4633`) |
| carried the shard, and there are no parent statistics or the parent left the counts out | left out: unknown |

- A pool metric that sums over shards is published only when every shard line has the value. One unknown shard hides the total; it never makes a partial sum.
- The counts repair themselves: a shard becomes known the next time it is reduced. After a discontinuity the pool totals return when every shard with a run has been reduced once.
- The reducer's final state is the only source, orphan retirements included (`CAS/Gc/CasBlobInDegree.cpp:988-996`). No second, incremental total of references exists.

Life line:

| Field | Meaning |
|---|---|
| `life` | the catalog incarnation of the namespace, 32 hex characters, as the key of `CasFoldSeal::ref_lives` (`CasFoldSealFormat.h:193-194`) |
| `cursor_epoch`, `cursor_seq` | the life's cursor in the seal of this attempt: the position the sums describe |
| `manifests_owned` | the owned count of D.5 |
| `manifests_owned_bytes`, `owned_payload_bytes`, `owned_inline_payload_bytes` | the byte sums of D.5; left out together when they are unknown |

- **A life with an unknown owned count has no line.** Absence is the validity flag: unknown cannot be mistaken for zero, and an unknown life costs no bytes. A line without the three byte fields is a life with a known count and unknown byte sums.
- A life that is terminally removed but still in the catalog keeps a line with every value 0: known zero, until it leaves the catalog.
- A life is identified by its incarnation, never by its name: a reborn namespace has another `life` and inherits nothing (`CasGc.cpp:3270-3280`).
- A life in state `Removing` keeps its line until its terminal removal folds.
- A new leader accepts a life line only when its cursor equals the life's cursor in the adopted seal. They are written together, so a mismatch means a damaged object: the life is unknown.

**Example.**

```
{"type":"cas_fold_stats","version":1}
{"generation":"45679","attempt":"987655","has_parent":1,"round":"123456","written_at_ms":"1764806400000","gc_id":"0123456789abcdef0123456789abcdef","server_root_id":"srv-a","gc_shards":2,"namespaces_live":"4321","namespaces_creating":"2","namespaces_removing":"17","namespaces_stuck_removing":"0","namespaces_held":"0","server_roots_live":"12","server_roots_fenced":"3","ref_logs":"654321","seal_bytes":"812345","lives_known":"4336","lives_unknown":"2","lives_checksum":"00112233445566778899aabbccddeeff"}
{"shard":0,"blobs_referenced":"234567","blob_references":"345678","blobs_pending_delete":"12345","blobs_with_confirmed_delete_intents":"2345","blobs_pending_delete_bytes":"5432109876","run_bytes":"20111222","oldest_unconfirmed_condemn_round":"123400"}
{"shard":1,"blobs_pending_delete":"0","blobs_with_confirmed_delete_intents":"0"}
{"head_end":2}
{"life":"0f3a5c7e9b1d2f4a6c8e0a1b3d5f7092","cursor_epoch":"7","cursor_seq":"88123","manifests_owned":"1204","manifests_owned_bytes":"9876543","owned_payload_bytes":"98765432109","owned_inline_payload_bytes":"1234567"}
{"n":1}
```

Shard 1 was carried and never counted, so `CASBlobsReferenced`, `CASBlobReferences`, `CASDeduplicationRatio`, `CASBlobsPendingDeleteBytes` and `CASGCSealAndRunsBytes` are absent for this generation. The pending-delete bytes exist only here, summed per shard: the seal is not changed for them. Two lives have unknown byte sums, so the three byte sums are absent and `CASNamespacesWithoutStatistics` is 2; `CASManifestsOwned` is published if those two lives have lines with a known count. (The example shows one of the 4336 life lines.)

Size, computed from this encoding: the pool line about 0.7 KiB, a shard line 120 to 250 bytes, a life line about 200 bytes. Head: 1 KiB for 1 shard, 16 KiB for 64, 250 KiB for 1024. Lives: 2 MiB for 10000 known lives, 20 MiB for 100000.

**Discontinuity.** The parent statistics cannot be continued: the parent seal has no `stats_checksum`, because an older binary led that round, or the object it names is absent or fails the checksum. A leader of a current binary cannot commit a round without writing the object.

- The next leader does not look for an older statistics object. It starts a chain: `has_parent` = 0.
- Round-derived values: complete at once; they need no parent.
- Shard counts: unknown for carried shards until each is reduced.
- Life sums: every life that exists becomes unknown, count and bytes. The zero-ownership repair of D.5 needs a known count, so it does not apply to them. Lives created later, and folded from their first record, get sums.
- A parent object that is absent although the seal names it, or that fails its checksum, starts a chain as above, and the leader logs an error. A failed read of the object is not a discontinuity: the round attempt fails and retries.

**Pruning: no new deleter.**

- `pruneSupersededGenerations` deletes a superseded generation by its prefix `gc/gen/<generation>/` (`CasGc.cpp:5149-5228`; the prefix delete at `:5223` lists the prefix and removes every key, `:5112-5133`). That covers every attempt of the generation: the adopted statistics object goes with its seal, a losing attempt's object with that attempt's other artifacts.
- `ReclaimUnusedGenerations` deletes by the same prefix (`CasGc.cpp:1554`).
- A generation the live seal still references is skipped by the prune (`CasGc.cpp:1491-1493`); its statistics object stays as long as its runs do.

**Who reads it, and when.**

| Reader | Reads | When | Requests |
|---|---|---|---|
| leader that holds a parent object in memory | nothing, when the held object's generation, attempt and checksum equal those of the adopted parent seal. Otherwise it reads the object as below: the process may have lost the lease and regained it after another leader advanced the state | | 0 |
| leader after a takeover or a restart | the whole adopted object, to continue shard counts and life sums | once, in its first round | 1 `GET`; the round already reads the parent seal (`CasGc.cpp:5342`), which gives `stats_checksum` |
| follower | the first two lines of the adopted seal, then the head of the statistics object; both are streamed reads that stop early, and both objects are stored uncompressed | on a scheduled tick, when `(snap_generation, snap_attempt)` of the `gc/state` it already reads differs from the pair it publishes, and at least 60 s passed since its last statistics read | 2 per generation change, at most 2 per minute |
| `system.cas_gc`, asynchronous metrics | the struct of D.2 | at read time | 0 |

- A follower verifies the checksum from the seal. A mismatch or a missing object means "no statistics for this generation" on that follower: its pool metrics become absent; nothing fails.
- Goal 6 holds: a number is published only from an object that the adopted seal names.
- `cas-inspect` gets a decoder for the object (CAS-57, this object only).

### D.5 Per-life manifest sums {#d-life-sums}

**What is kept, per namespace life.** Four numbers over the distinct manifests that a committed ref or an unfinished part owns at the life's adopted cursor: their count, the stored bytes of their bodies, the payload bytes of all their files, and the payload bytes of their inline files.

The fold has all four when a body read succeeds, for an add and for a removal (`Gc::foldManifestEdges`, `CAS/Gc/CasGc.cpp`):

| Number | Source |
|---|---|
| stored bytes of the body | `got->bytes.size()`: the object as stored, envelope and compression included (`:1772`) |
| payload bytes | the sum of `ManifestEntry::size` over all entries after the decode (`:1777`). `size` covers both placements (`CAS/Formats/CasPartManifestFormat.h:61-72`); a sum of `blob_size` alone would miss inline files |
| inline payload bytes | the sum over the entries with inline placement |

They must be computed after the identity checks (`:1778-1808`) and outside the branch that emits blob changes (`:1810-1818`): an empty or inline-only manifest emits no blob change and still counts.

**Where the staging attaches.** Seven points, all in `CasGc.cpp`:

| # | Point | Line | What happens there |
|---|---|---|---|
| 1 | staging per ref log record | `:3663-3664` | a third buffer next to `log_deltas` and `log_mf_cleanup` |
| 2 | fill | the `foldManifestEdges` calls of the record; the missing-body branches at `:3674-3709` | a transition stages its sign for the count; a successful read also stages the three sizes; a transition whose body was not read makes the life's byte sums unknown (below) |
| 3 | discard | `:3735-3736` | a record that hits a hold is dropped with its staged changes |
| 4 | merge | `:3738-3745` | a record that folded whole moves its staged changes to the round's buffer of the life |
| 5 | abort | `:3992-3996` | a ref-fold abort clears every staged change of the round, as it clears `deltas` |
| 6 | write | `:4822-4830` | the statistics object is encoded from parent sums plus the round's buffers and written before the seal |
| 7 | publish | `:1456-1471` | the values become the published ones only after the replacement of `gc/state` succeeds |

- Two boundaries, not one: "the record was accepted into this attempt" (points 3, 4) and "the attempt was adopted" (point 7). `TxnApplyLedger::markCommitted` (`:3741`) is the first, not the second.
- A round whose deletions are suppressed still advances cursors (`:4345-4346`), so it still counts its accepted records.
- A life has sums only when its fold began at `{life_epoch, 1}` (`:3370-3373`: the cursor in the parent seal is `{}`) and the parent chain gives its line since.

**Contract: trusted ownership histories.** The fold does not validate membership. It trusts the ref log that a writer accepted, applied once per record in cursor order.

- `manifestEdgesOfTxn` classifies every owner transition of a record by shape (`CAS/Pool/CasRefProtocol.cpp:778-812`, called at `CasGc.cpp:3622`): `AddPrecommit` gives +1; `RemovePrecommit` and `RemoveCommitted` give -1; `Promote` and `Move` give nothing, because the manifest keeps an owner.
- The fold keeps no owned set, so by itself it cannot tell that a +1 names a manifest that was not owned, or that a -1 names one that was.
- The writer checks this. `RefTableState::applyOwnerTransition` checks every shape against the table's owned set before the record is appended and again on every replay (`CasRefProtocol.cpp:296-348`): an `AddPrecommit` of a manifest that already has an owner is `CORRUPTED_DATA` (`:302-313`); a removal whose exact binding is absent is `CORRUPTED_DATA` (`:325-327`, `:338-341`).
- So, under the contract, +1 is an entry into the owned set and -1 is an exit. A log that violates the writer's invariant, for example a duplicate add of an inline-only manifest, makes the sums wrong without any anomaly in the fold, as it makes the ref table wrong. Version 1 accepts that.

Rejected for version 1, each with its cost:

| | Signal | Cost per round | What it would add |
|---|---|---|---|
| 2 | a count and an additive hash of the owned manifest ids per life, checked against the writer's checkpoint snapshot (`checkpoint_snapshot_id`, `CAS/Formats/CasRefCkptFormat.h`) when the fold crosses it | one `GET` and one decode of a ref snapshot per life per snapshot publication: megabytes for a table with many parts | a proof of the set, not of the sums: the snapshot has no sizes (`CAS/Formats/CasRefSnapshotFormat.h:37-58`) |
| 3 | replay of `RefTableState` in the fold for every life with new records | the owned set of each such life in memory, rebuilt from snapshot and logs each round | independent validation; this is the cost of a baseline pass in every round |
| 4 | a map of manifest id to its three sizes per life in the statistics object | durable state proportional to the manifests of the pool, rewritten every round | independent validation; also survives a missing body at removal |

**Count and byte sums are separate.**

- The owned count of a life follows the transitions. It needs no body, so it is known for every life folded from its first record.
- The byte sums need the body. A transition whose body the fold did not read makes the life's byte sums unknown; the count still moves.
- **Zero-ownership repair.** When the owned count of a life reaches 0, its byte sums are 0 and known again. The change is staged with the record and adopted with the cursor, like any other.
- The repair needs no `LIST`, no extra pass and no list of skipped manifests. It repairs the missing-body cases of a life folded from its start; it cannot give sums to an old life with owned manifests.
- A life that is terminally removed but still in the catalog is known zero.

**When a life's values become unknown.**

| Event | Count | Byte sums | How often |
|---|---|---|---|
| the life existed before a leader with this change first folded it | unknown | unknown | **every table of a pool that predates the change**, until the table is dropped |
| a discontinuity (D.4) | unknown | unknown | once per round led by an older binary, during a rolling upgrade or after a downgrade of a server that then leads; or a missing or damaged statistics object |
| an `AddPrecommit` skipped because its body is absent and its build is proven dead (`CasGc.cpp:3684-3704`) | +1 | unknown until the count reaches 0 | after a writer died with an unfinished part whose body was removed before GC read it. Counted by `dead_precommits_skipped`; its rate on a real pool was not measured |
| a `RemovePrecommit` whose body is absent (`CasGc.cpp:3674-3675`) | -1 | unknown until the count reaches 0 | the second half of the case above |
| a hold, a deferred round, a suppressed round, a ref-fold abort, a leader change | unchanged | unchanged: the sums stay at the adopted cursor | |
| a committed ref whose body is absent | unchanged | unchanged: the fold holds the namespace (`:3706-3736`) and the cursor does not pass the record | |

So:

- On a **new pool** the count is published from the first round. The byte sums are published from the first round, are hidden while a life has a dead unfinished part with an unread body, and return when that life's owned count reaches 0.
- On an **existing pool** every sum is absent and `CASNamespacesWithoutStatistics` equals the number of old tables. The sums appear only when the last table that predates the change has been dropped.
- After **a discontinuity** the pool is in the state of an existing pool again.

The four manifest metrics are therefore useful on pools created after the change and absent on older ones. What changes that is a way for an old life to get sums: the baseline pass below.

**The baseline pass: deferred.** It would give sums to lives that predate the change, by reading the bodies of the manifests a life owns. Its rules, from the review (`astra_baseline.findings.txt`, section A):

- one exact owned set at the life's adopted cursor; continue only while that cursor stays; restart the life when it moves; discard unfinished work on a leader change;
- the snapshot it starts from must be validated, and a snapshot above the adopted cursor means no baseline in that round;
- an owned manifest whose body cannot be read leaves the life unknown; the pass creates no hold and moves no cursor.

It is left out because those rules make a busy life restart forever, and because "the owned set at a fixed position" has no helper in the code today (`CAS/Gc/CasOrphanManifestSweep.cpp:289-318` recovers owners at a position it may resample).

### D.6 Live keys of `system.cas_gc.phase_metrics` {#d-live-keys}

The column holds only the keys below. A key recorded once at the end of a phase is not in it; the finished `Phase` row has it. Each live key is backed by a counter that exists in a loop of the phase. A live value is "as of the last update point": a page, a chunk, a batch of jobs, a GC shard. No key advances per request.

Cites are in `CAS/Gc/CasGc.cpp` unless a file is named.

| Phase | Live key | Counter | Update point |
|---|---|---|---|
| `ReconcileNamespaceCatalog` | `namespace_catalog_rows_removed` | `completed_erases` (`CAS/Gc/CatalogLifecycleReconciler.cpp:187`, `:197`) | each catalog write inside `reconcile` (called at `:6389`); needs a callback into the reconciler |
| | `namespace_creations_cancelled` | `cancelled_creating` (same file, `:77`) | same |
| `PlanFold` | `ref_objects_listed` | `scan.keys.size()` (`:5389`) | each `LIST` page (`:5402-5407`) |
| | `namespaces_listed` | `scan.max_log_by_life.size()` (`:5397`) | same |
| `ReadRefChanges` | `ref_logs_applied` | `logs_applied` (`:3754`) | behind the progress clock of the phase (`logProgress`, `:3469-3483`), and when a namespace ends (`:3937`, `:3954`) |
| | `blob_reference_changes_emitted` | `deltas.size()` (`:2784`) | same |
| | `ref_transactions_opened` | `ledger.txns.size()` (`:2787`) | same |
| | `namespaces_folded`, `namespaces_clamped` | `intake_tables_changed` (`:3881`), `intake_tables_clamped` (`:3884`) | when a namespace ends |
| | `ref_log_reads_issued`, `ref_log_reads_used`, `manifest_reads_issued`, `manifest_reads_used`, `checkpoint_reads_issued`, `checkpoint_reads_used` | `ReadFamilyStats` of the three read families (`CAS/Gc/CasGcReadAhead.h:39-50`) | behind the progress clock; the round thread copies the stats it owns |
| `ReduceBlobReferences` | `shards_carried` | `shards_pure_carry` (`:4632`) | each GC shard finished (loop at `:4623`) |
| | `candidate_heads_issued`, `candidate_heads_used`, `pending_heads_issued`, `pending_heads_used` | `ReadFamilyStats` of the two `HEAD` families | each GC shard finished |
| `DeleteScheduledBlobs` | `blob_deletes_scheduled` | `redelete_jobs_scheduled` (`:1155`, added to at `:797`) | each batch of delete jobs, after it returned and its answers were applied (`:799-836`) |
| `CommitRound` | `generations_pruned` | `pruned` (`:5187-5189`) | each generation pruned |
| `ReclaimUnusedGenerations` | `objects_deleted`, `generations_reclaimed` | `objects_reclaimed` (`:1556`), `handed_off.size()` (`:1515`) | each generation reclaimed (loop at `:1533`) |
| `DeleteReleasedManifests` | `released_manifests_deleted` | the entries of a flushed chunk (`:1610-1612`) | each chunk, after its batch delete returned |
| `DeleteOrphanManifests` | `orphan_manifests_deleted`, `orphan_manifests_already_absent` | `sweep.deleted` (`:1686`), `sweep.skipped` (`:1688`) | each nominated manifest (loop at `:1659`); each iteration is one `HEAD` and one delete |
| `DeleteRemovedNamespaceObjects` | `objects_listed`, `objects_deleted` | `janitor_result.keys` (`:503`), `janitor_result.deleted` (`:504`) | each page (loop at `:495`) |
| `DeleteFoldedRefObjects` | `ref_objects_planned`, `ref_objects_deleted`, `namespaces_skipped` | `stats.objects_planned` (`:5034`), `stats.objects_deleted` (`:5075`), `stats.namespaces_skipped` (`:5053`) | each delete chunk (`:5075`); each namespace (loop at `:4918`) |

Phases with an empty map: `AcquireLease`, `CheckMountLeases`, `ReadParentSeal`, `GroupRefObjects`, `LoadFoldState`, `ListDeletionIntents`, `WriteFoldSeal`. Each is one to a few requests or an in-memory step.

32 live keys in 11 phases.

What the first draft called live and is not:

| Claim | What the code does |
|---|---|
| `bodies_deleted` is a live count of deleted bodies | It advances after all jobs of a batch have finished (`waitForAllToFinish`, `:799`; the apply loop, `:833-836`; the increment, `:715`). It counts every answer: removed, already absent, replaced (`:688-690`). It is `phase_done` of `DeleteScheduledBlobs`, described as "deletes answered", and no column of `system.cas_gc`. |
| `blobs_condemned`, `blobs_deleted`, `manifests_deleted` columns "so far" | `RoundReport::deleted` is filled after the phase (`:1390-1395`). Draft 3 has no such columns in `system.cas_gc`. |
| the seven planning keys of `ReadRefChanges` (`namespaces_with_new_records`, ...) are live | They are set once during planning and do not move. Not in the list. |
| the 15 read-ahead keys with wait and apply times are live | The read-ahead documents its counters as "owner thread only" (`CasGcReadAhead.h:38`, `:80`). The round thread may copy the six counts above at an update point; the wait and apply times stay for the finished row. |
| a pointer to a local `ProfileEventsScope` | replaced by the round thread group (D.2) |

**Mechanics.** `GcPhaseTimer` stores its keys in a private map written by the round thread and moved into the record in the destructor (`CAS/Gc/CasGcPhaseTimer.h:50-59`). No lock, no reader.

- New: `GcPhaseTimer::publish(done, total, keys)` copies the given values into the phase record of the struct of D.2, under its lock. The round thread calls it at the update points above. One uncontended lock and a few assignments per call.
- Every update point has just made at least one store request, except the progress clock of `ReadRefChanges`, which is already rate-limited.
- No counter becomes an atomic. The alternative (atomics read by pointer) fails silently when a counter is a local declared after the timer; a stale value is the worst case of `publish`.
- The reconciler's two counters and `scan` of `enumerateRefPrefix` are out of reach of the round function: they need a callback (`enumerateRefPrefix` already takes a page hook, `:5412`).

Not established: how often `reconcile` turns its loop.

### D.7 Derived stored bytes: GC state {#d-gc-state-bytes}

The only stored-bytes value GC derives in version 1 is the size of its own state. It needs no request: the round has the bytes of every object it writes.

| Part | Source | Kept in the statistics object |
|---|---|---|
| the run of a GC shard | `run_bytes.size()` where the reducer writes the run (`CAS/Gc/CasBlobInDegree.cpp:1013-1020`): one run object per reduced shard per round | `run_bytes` on the shard line; a carried shard copies the parent's value; unknown when no parent has it |
| the seal | `seal_body.size()` (`CAS/Gc/CasGc.cpp:4823-4824`); today the key `seal_bytes` of the phase row | `seal_bytes` on the pool line |

`CASGCSealAndRunsBytes` is the sum of `run_bytes` over all GC shards plus `seal_bytes`. It is absent while any shard's run size is unknown, by the rule of D.4.

What it does not include:

- generations that are superseded and not yet pruned, and the artifacts of attempts that were never adopted;
- the outcome logs of the round (`CasGc.cpp:1350`) and of earlier rounds;
- the statistics object itself;
- `gc/state`, `gc/hb`, `gc/maintenance_state`: three small objects of fixed shape;
- everything under `gc/server-roots/`: mount state, not GC state;
- deletion intents under `blob-intents/`.

So it answers "how large is the state a round reads and rewrites", which is what grows with the pool, and not "how many bytes are under `gc/`". The second is in no metric; `fsck` lists `gc/` only as part of its own checks.

No other kind has derived stored bytes in version 1: not blobs, not ref objects, not intents. Manifests have `CASManifestsOwnedBytes` (D.5), for owned manifests only and only when every life is known.

## Appendix E: commands {#appendix-e}

Old output is that of the stabilization branch `becd37dbdf99`, which adds `outcome` to `SYSTEM CAS GC RUN`, per-shard lines to `cas-gc-dryrun` and hold fields to `cas-inspect` (D9).

### E.1 Conventions {#e-conventions}

**Result sets (R4.1).** Every result set starts with `disk_name`. Names and units are those of the glossary and of Appendices B to D.

**No constant `status` column.** A statement has a `status` column only when a returned row can have more than one value. `SYSTEM CAS GC REBUILD` and `SYSTEM CAS FSCK` have none.

**The JSON-lines contract of the tools (R4.2).** Stated once; every `clickhouse-disks cas-*` command follows it.

| Rule | |
|---|---|
| Stream | stdout carries only JSON lines: one object per line, UTF-8, no pretty printing. Progress, notes, warnings and the text of a failure go to stderr. |
| `kind` | every line has a string field `kind`, first in the object. Values: `summary` (one per run, last line of a successful run), `object` (one per object in a detail listing), `gc_shard` (one per GC shard), `error` (one, last line of a failed run). |
| Integers | JSON numbers, never strings, also above 2^53. A reader must parse them as 64-bit integers. |
| Enums | strings, with the PascalCase values of the tables. |
| Unknown | `null`: an applicable measure that was not determined, or a count whose check did not run. A measured zero is `0`. |
| Booleans | fields named `is_*`, as numbers `0` or `1`, as in SQL. |
| Arrays | JSON arrays; an empty array is `[]`, not `null`. |
| Field names | the column names of the SQL statement of the same job. A tool has no field the statement lacks, except on `object` and `gc_shard` lines. |
| Errors | a failed run prints its `summary` line if it has one, then `{"kind":"error","error_code":<number>,"error_name":"<name>","error":"<message>"}`, and exits non-zero. The same text goes to stderr. |
| Exit status | 0 on success, 1 on any exception: the batch contract of `clickhouse-disks` (`exits_nonzero_on_error`). |

One example per tool:

```
cas-fsck          {"kind":"summary","disk_name":"cas","is_complete":1,"incomplete_reason":"","checks":["RefLogs","Reachability","GCMetadata","IntentListing"],"objects_reachable":18234,"objects_missing":0,"blobs_with_stale_references":null,"namespaces_with_broken_ref_logs":0,"verification_read_failures":0,"blobs_reachable":15012,"blob_references_reachable":22410,"deduplication_ratio":1.49}
cas-fsck --detail {"kind":"object","class":"UnreachableAwaitingGC","object_key":"p/blobs/ch128/0f/0f3a...","stored_bytes":4096,"referenced_by":[]}
cas-gc-dryrun     {"kind":"gc_shard","gc_shard":3,"status":"Refused","blobs_previewed":null}
cas-gc-rebuild    {"kind":"summary","disk_name":"cas","round":123457,"generation":45680,"parent_generation":45679,"namespaces":4321,"namespaces_clamped":0,"gc_shards":64,"refs_committed":1200345,"precommits_live":12,"manifests_unowned":3,"blob_references":34567890,"is_baseline_absent":0}
cas-inspect       {"kind":"object","object_key":"p/gc/gen/45680/attempt/987656/fold_stats","format":"cas_fold_stats","generation":45680,"attempt":987656,"round":123457,"gc_shards":64}
cas-drop-member   {"kind":"summary","disk_name":"cas","status":"Deferred","target_server_root_id":"srv-b","namespaces_removed":17,"namespaces_already_removed":0,"namespaces_pending_gc":17,"refs_removed":5300,"precommits_removed":2,"manifests_removed":0,"staging_objects_removed":4,"mount_objects_removed":3,"warnings":[]}
cas-migrate-pool  {"kind":"summary","disk_name":"cas","status":"MarkersLeft","min_reader_generation":4,"mount_slots_read":12,"legacy_markers_read":88000,"legacy_markers_deleted":87990,"legacy_markers_changed":10,"legacy_markers_absent":0}
a failed run      {"kind":"error","error_code":246,"error_name":"CORRUPTED_DATA","error":"cas-fsck: 2 namespace(s) have a hole in their ref log"}
```

**Error codes (R4.4).** One rule for every statement and tool:

| Condition | Error |
|---|---|
| a malformed or impossible request: no disk name, not a CAS disk, a tool on a disk not opened read-only | `BAD_ARGUMENTS` |
| established corruption: the command read the data and the data is wrong | `CORRUPTED_DATA` |
| data that could not be read: a failed `GET`, `HEAD` or `LIST` | the error of that request, unchanged (`S3_ERROR`, `NETWORK_ERROR`, ...) |
| the deadline of the command | `TIMEOUT_EXCEEDED` |
| a killed query, a stop request | `QUERY_WAS_CANCELLED`, `ABORTED` |

`CORRUPTED_DATA` never stands for "could not check". Today `cas-fsck` throws `BAD_ARGUMENTS` for every finding (`programs/disks/CommandFsck.cpp:237-282`) and `cas-gc-rebuild` for a refusal.

### E.2 SQL statements {#e-sql}

**`SYSTEM CAS GC RUN [disk]`**. One row per disk.

| | |
|---|---|
| Old (23 columns) | `disk` `String`, `acquired_lease` `UInt8`, `deferred` `UInt8`, `round`, `candidates_marked`, `objects_deleted`, `objects_absent`, `objects_replaced`, `objects_spared`, `manifests_deleted`, `entries_condemned`, `entries_intent_confirmed`, `entries_bodies_deleted`, `entries_body_delete_failed`, `fence_outs`, `anomalies`, `pending_candidates`, `pending_condemned`, `pending_retired`, `entries_graduated`, `entries_redeleted`, `entries_redelete_failed` (all `UInt64`), `outcome` `String` |
| New (18 columns) | `disk_name` `String`, `status` `Enum8('Ok' = 2, 'NotLeader' = 3, 'Deferred' = 4)`, `round_id` `String`, `round` `UInt64`, `is_committed` `UInt8`, `duration_microseconds` `UInt64`; the round counters `blobs_condemned`, `blobs_scheduled_for_deletion`, `blobs_deleted`, `blobs_already_absent`, `blobs_replaced`, `blobs_spared`, `blob_deletes_failed`, `manifests_deleted`, `mounts_fenced`, `namespaces_held` (all `UInt64`); the backlog `blobs_pending_delete`, `blobs_with_confirmed_delete_intents` (both `Nullable(UInt64)`) |
| Removed | `acquired_lease`, `deferred`, `outcome` (now `status`); `candidates_marked` (equals `entries_condemned`); `entries_bodies_deleted` (now `blobs_deleted` + `blobs_replaced`); `pending_candidates` (`blobs_pending_delete` minus `blobs_with_confirmed_delete_intents`); the three compatibility names |
| Redefined | `blobs_deleted` includes `blobs_already_absent`; `manifests_deleted` includes orphan manifests (Appendix C.1) |
| Status | the values of `system.cas_gc_log` that a returned row can have, with the same numbers. A follower returns `NotLeader` and does not throw (decision of CAS-132). |
| Missing values | On `NotLeader` the attempt observed no backlog: both backlog columns are `NULL`, `round` is 0, the round counters are a measured 0. The backlog columns are filled only from a condemned summary the attempt read: the seal it committed on `Ok`, the adopted seal that `rowDecisionDue` read on `Deferred` (`CAS/Gc/CasGc.cpp:1012`); otherwise `NULL`. `is_committed` is 1 only on `Ok`. |
| Errors | `BAD_ARGUMENTS`: not a CAS disk, or no CAS disk exists. A round that fails throws its own exception; the `RoundFinish` row has the same code. |

The first draft had `leader_server_root_id` here. The spec's list does not; `system.cas_gc` has it (CAS-133).

**`SYSTEM CAS GC REBUILD disk [FORCE]`**. One row.

| | |
|---|---|
| Old (13 columns) | `disk`, `performed` `UInt8`, `round`, `generation`, `namespaces`, `shards`, `committed_refs`, `live_precommits`, `unowned_alive_manifests`, `edges`, `clamped_shards`, `virgin_by_enumeration` `UInt8`, `adopted_seal_generation` |
| New (12 columns) | `disk_name` `String`, `round`, `generation`, `parent_generation`, `namespaces`, `namespaces_clamped`, `gc_shards`, `refs_committed`, `precommits_live`, `manifests_unowned`, `blob_references` (all `UInt64`), `is_baseline_absent` `UInt8` |
| Renames | `shards` to `gc_shards`; `committed_refs` to `refs_committed`; `live_precommits` to `precommits_live`; `unowned_alive_manifests` to `manifests_unowned`; `edges` to `blob_references`; `clamped_shards` to `namespaces_clamped`; `virgin_by_enumeration` to `is_baseline_absent`; `adopted_seal_generation` to `parent_generation` |
| Removed | `performed`: a returned row always has 1. No `status` column replaces it. |
| Totals | `blob_references` is the D8 count over all GC shards, at this generation: population, cut and definition of `CASBlobReferences` (inference: the rebuild writes the same runs the reducer counts), so the name is shared (R4.5). The same numbers are the `counters` of the `GCStateRebuild` row. |
| Errors | `BAD_ARGUMENTS` for argument errors. A refusal throws and writes a `GCStateRebuild` row with `status` = `Failed` (CAS-142). Its code follows E.1: `CORRUPTED_DATA` when the cause is damage (a missing prior seal, `CAS/Gc/CasGc.cpp:5546-5554`); the error of the read when a read failed; `ABORTED` when the state forbids it. Today every refusal is `BAD_ARGUMENTS`. Inference: the refusal causes were not all read. |

**`SYSTEM CAS FSCK disk`**. One row with the field set of E.4.

| | |
|---|---|
| Returns | the row whenever the scan produced a report: complete or cut short, with or without findings. Findings are counts in the row, not an exception: a monitoring query needs the numbers. |
| Throws | only when no report exists: `BAD_ARGUMENTS`; the error of the read when a read the scan cannot go on without failed; `QUERY_WAS_CANCELLED`. |
| Gap | The statement runs the summary scan only and has no deadline (CAS-55). `checks` says which checks ran; a count whose check did not run is `NULL`. |
| Metrics | The server keeps the last report in memory and publishes it as the `CASFsck*` asynchronous metrics with its age (Appendix D.3). The offline `cas-fsck` publishes nothing. |

**`SYSTEM CAS GC STOP disk`, `SYSTEM CAS GC START disk`, `SYSTEM CAS FORGET disk`**. No result set, old and new. All three are idempotent and run under `ON CLUSTER`; `system.cas_gc`.`state` and `system.cas_mounts`.`lifecycle` show the effect.

| | |
|---|---|
| Errors | `BAD_ARGUMENTS`: no disk name, or not a CAS disk. `GC START` on a decommissioned pool throws a typed error (the code was not read). |

**`SYSTEM CAS DROP POOL MEMBER '<server_root_id>'`**. One row.

| | |
|---|---|
| Old (11 columns) | `server_root_id`, `namespaces_removed`, `namespaces_already_removed`, `committed_refs_removed`, `precommits_removed`, `manifest_debris_removed`, `staging_objects_removed`, `mountpoint_objects_removed`, `member_retired` `UInt8`, `warnings` `String` (joined with `"; "`), `namespaces_pending_gc` |
| New (12 columns) | `disk_name` `String`, `status` `Enum8('Ok' = 1, 'Deferred' = 4)`, `target_server_root_id` `String`, `namespaces_removed`, `namespaces_already_removed`, `namespaces_pending_gc`, `refs_removed`, `precommits_removed`, `manifests_removed`, `staging_objects_removed`, `mount_objects_removed` (all `UInt64`), `warnings` `Array(String)` |
| Renames | `server_root_id` to `target_server_root_id`; `committed_refs_removed` to `refs_removed`; `manifest_debris_removed` to `manifests_removed`; `mountpoint_objects_removed` to `mount_objects_removed` |
| Removed | `member_retired`: now `status` |
| Status | `Ok`: the member is retired. `Deferred`: namespaces wait for GC (`namespaces_pending_gc` > 0); run the statement again later. Not constant, so the column stays. The numbers are those of `status` of `system.cas_log`. |
| Errors | `BAD_ARGUMENTS` for argument errors. Refusals of the removal keep their codes (not read). |

### E.3 `clickhouse-disks` commands {#e-tools}

All output follows the contract of E.1.

**`cas-fsck`**

| | |
|---|---|
| Old stdout | line 1: 37 `key=value` tokens and, when partial, ` partial=1 reason='...'`; then `note: ...` lines; with `--detail`, rows `<class>\t<key>\t<size>[\t<reachable_from>...]` |
| Old stderr | progress lines `cas-fsck: <phase>: ...` |
| New stdout | one `summary` line with the field set of E.4; with `--detail`, before it, one `object` line per object: `class`, `object_key`, `stored_bytes`, `referenced_by` |
| New stderr | progress and the notes |
| Class words | PascalCase, the vocabulary of the fields: `Reachable`, `Missing`, `Unreachable` (manifest debris), `UnreachablePendingDelete`, `UnreachableAwaitingGC`, `UnreachableUnaccounted`, `StaleReference`, `GCMetadataCorrupted`, `RefLogBroken`, `Unchecked`, `Unattributed`, `PendingCleanup`, `IntentMatchingBlobVersion`, `IntentForReplacedBlob`, `IntentForAbsentBlob`, `IntentMalformed`, `ReadFailure`, `PendingDeletePresentWithoutIntent`, `PendingDeleteAbsentWithoutIntent`, `PendingDeleteInvalidVersion`, `PresentAfterDelete`, `LegacyMarker`. Today they are hyphenated words (`pending-gc`, `stale-edge`). |

Process exit status and error code of `cas-fsck`, by the first row that matches. The `summary` line is printed first in every case but row 1. The error code is `error_code` of the `error` line.

| # | Condition | Process exit status | Error code |
|---|---|---|---|
| 1 | argument error | 1 | `BAD_ARGUMENTS` |
| 2 | any corruption finding above 0 (the fields marked "corruption" in E.4), also when the scan is incomplete | 1 | `CORRUPTED_DATA` |
| 3 | `verification_read_failures` > 0 | 1 | the code of the first failed read, from `first_read_error_code` |
| 4 | `is_complete` = 0 | 1 | `TIMEOUT_EXCEEDED` |
| 5 | otherwise | 0 | none |

- Row 2 before row 3 and row 4: an established finding stays true whatever else the scan could not do.
- Row 3 before row 4: an unread object names a cause; a deadline does not.
- `blobs_with_stale_references` is a corruption finding and follows row 2. Today the hard-finding list has it (`CAS/Tools/CasFsck.h:289`) and the tool exits 0 on it with a note (`programs/disks/CommandFsck.cpp:121-126`). Resolved toward the list: the blobs it counts never become deletable, and the code's own comment says the note is what hid them (`CommandFsck.cpp:114-118`). The check runs only with `--detail`; without it the field is `null` and row 2 cannot fire on it.
- A clean exit with a check not run is still exit 0. The `checks` field says which checks ran; a caller that needs a check asks for it and tests the field.

**`cas-gc-dryrun`**

| | |
|---|---|
| Old stdout | `preview_deletes=N`; `snapshot=none\|adopted`; one `gc_shard_deletes=<shard>:<count\|refused>` line per shard; rows `<reason>\t<key>\t<size>`; then `refused_shards=N` and `refused\t<text>` rows |
| New stdout | one `gc_shard` line per shard: `gc_shard`, `status` (`Ok`, `Refused`), `blobs_previewed`; one `object` line per candidate: `class`, `object_key`, `stored_bytes`; one `summary` line: `disk_name`, `snapshot` (`None`, `Adopted`), `blobs_previewed`, `gc_shards_refused` |
| Class words | `Unreachable`, `DeleteScheduled` (old `pending`), `Condemned` (old `candidate`), `IntentOnly` (old `standing`) |
| Exit and errors | row order as `cas-fsck`: exit status 1 with error code `CORRUPTED_DATA` on a missing fold seal or a refused shard; 1 with the error of the read when the snapshot could not be read (today `ABORTED`); 1 with `ABORTED` when `gc/state` moved at every read; else 0 |

**`cas-gc-rebuild [--force]`**

| | |
|---|---|
| Old stdout | one line `performed=0\|1 round=.. generation=.. namespaces=.. shards=.. committed_refs=.. live_precommits=.. unowned_alive_manifests=.. edges=.. clamped_shards=..`; on refusal `refusal=<text>` |
| New stdout | one `summary` line with the columns of `SYSTEM CAS GC REBUILD`. Today the tool lacks `virgin_by_enumeration` and `adopted_seal_generation`, which the statement has. |
| Exit and errors | 1 on refusal, with an `error` line; codes as the statement |

**`cas-inspect <key>`**

| | |
|---|---|
| Old stdout | one JSON document from `caInspectToJson` |
| New stdout | one `object` line: the same document on one line, with `object_key` and `format` added, and the field names of Appendices B to D where it shows the same fact (`server_root_id`, `manifest_id`, `blob_hash`, `ref_log_id`, `round`, `gc_shards`, `writer_epoch`); a decoder for the statistics object |
| Stderr | label warnings, as today |
| Exit and errors | 1 when the key does not exist: `FILE_DOESNT_EXIST` (today `BAD_ARGUMENTS`: the argument is well formed, the object is absent). 1 with `CORRUPTED_DATA` when the object does not decode. |

Field renames of `cas-inspect`, read from `caInspectToJson` and its render functions (`CAS/Tools/CasInspect.cpp:113-493`) at `8a212b543b62`, and from `f111a868a866` of the stabilization branch, which adds `hold` and `never_folded` to a fold-seal coverage. 32 renames; they are rows of surface `tool.field` in the remap file. Every other field keeps its name. Booleans become `0` or `1` (E.1); `gc_fenced` keeps its name, as in `system.cas_mounts`.

| Object | Old field | New field | Note |
|---|---|---|---|
| ref snapshot, ref checkpoint, ref log, blob marker, run, deletion intent | `object` | `format` | value unchanged (`ref_snapshot`, `ref_ckpt`, ...); added on the formats that lack it |
| blob body (envelope header) | `kind` | `object_kind` | the line's own `kind` is `object` (E.1) |
| manifest | `ref` | `manifest_id` | one string `<writer_epoch>:<build_sequence>:<ordinal>`, as in `system.cas_log` |
| ref snapshot, ref log | `manifest_ref` | `manifest_id` | same form |
| ref log op | `expected_manifest_ref` | `expected_manifest_id` | same form |
| ref log | `txn_id` | `ref_log_id` | one string `<writer_epoch hex>-<sequence hex>`, as in `system.cas_log` |
| manifest | `root_namespace_id` | `namespace` |  |
| manifest entry, run row, deletion intent | `blob` | `blob_hash` | value unchanged: `<algorithm>:<hex>` |
| manifest entry | `blob_size` | `payload_bytes` |  |
| manifest entry | `inline_bytes_size` | `inline_payload_bytes` |  |
| deletion intent | `type`, `tag_hex` | `object_version` | one string `<dialect>:<value>` |
| condemned row of a run | `token` | `object_version` | one string `<dialect>:<value>` |
| condemned row of a run | `size` | `stored_bytes` | the `HEAD` size |
| condemned row of a run | `delete_pending` | `is_delete_intent_confirmed` | 0 or 1 |
| condemned row of a run | `marker_confirmed` | `is_marker_confirmed` | 0 or 1 |
| condemned row of a run | `standing` | `is_intent_only` | 0 or 1; the class word of `cas-gc-dryrun` |
| run, run reference of a fold seal | `shard` | `gc_shard` |  |
| run summary | `distinct_blobs` | `blobs` |  |
| run summary | `edges` | `blob_references` |  |
| run summary | `condemned` | `blobs_pending_delete` | the count; the `condemned` object of a row keeps its name |
| fold seal | `ref_lives` | `namespace_lives` | keyed by `namespace_life_id` |
| fold seal | `condemned_total` | `blobs_pending_delete` | per GC shard, as the shard line of D.4 |
| fold seal | `pending_total` | `blobs_with_confirmed_delete_intents` | same |
| fold seal | `oldest_nonpending_condemn_round` | `oldest_unconfirmed_condemn_round` | same |
| fold seal coverage | `never_folded` | `is_never_folded` | 0 or 1; field added by `f111a868a866` |
| GC state | `snap_generation` | `generation` |  |
| GC state | `snap_attempt` | `attempt` |  |
| GC state | `snap_pruned_through` | `pruned_through_generation` | as the `CommitRound` key |
| GC state lease | `owner` | `gc_id` |  |
| mount lease | `pid` | `process_id` | as `system.cas_mounts` |
| mount lease | `seq` | `renewal_sequence` | as `system.cas_mounts` |
| blob body (envelope header) | `header_len` | `header_bytes` |  |

Formats it cannot decode (`cas/ref_catalog`, `_pool_meta`, `gc/hb`, UX finding 12) are CAS-57, out of scope.

**`cas-drop-member <server_root_id>`**

| | |
|---|---|
| Old stdout | 10 lines `key=value`, then `warning=<text>` lines |
| New stdout | one `summary` line with the columns of `SYSTEM CAS DROP POOL MEMBER`, `warnings` as a JSON array |
| Status | `Ok`, `Deferred` |
| Exit and errors | 1 on error; codes unchanged |

**`cas-migrate-pool`**

| | |
|---|---|
| Old stdout | progress lines; one summary line `floor_read=.. probes_run=.. slots_read=.. condemned_rows=.. markers_read=.. bodies_listed=.. intents_confirmed=.. control_objects_written=.. slots_reread=.. floor_raised=.. legacy_markers_deleted=.. legacy_markers_changed=.. legacy_markers_absent=..`; then `migration complete` or a sentence about markers left |
| New stdout | one `summary` line |
| New fields | `min_reader_generation` (`floor_read`: the reader generation found in `_pool_meta`, `CAS/Tools/CasMigratePool.cpp:166`; not a flag), `is_reader_generation_raised` (`floor_raised`: this run sent the write that raised it, `CAS/Tools/CasMigratePool.h:49`), `mount_slots_read` (`slots_read`), `mount_slots_reread` (`slots_reread`), `blobs_pending_delete` (`condemned_rows`), `blobs_listed` (`bodies_listed`), `legacy_markers_read` (`markers_read`), `legacy_markers_deleted`, `legacy_markers_changed`, `legacy_markers_absent`, `intents_confirmed`, `control_objects_written`, `probes_run` |
| New stderr | progress and the closing sentence |
| Status | `Ok`: migrated, no marker left. `MarkersLeft`: migrated, markers remain for a rerun. |
| Exit and errors | 1 on error; codes unchanged |

The meaning of `probes_run` was not read.

### E.4 The `fsck` field set {#e-fsck}

One list for `SYSTEM CAS FSCK` and the `summary` line of `cas-fsck`: 42 fields. Three separate things (R4.3):

| | Fields | Meaning |
|---|---|---|
| completeness | `is_complete` `UInt8`, `incomplete_reason` `String` | 1: the scan reached its end. 0: it stopped at its deadline; every count is a lower bound and `incomplete_reason` says where it stopped. |
| coverage | `checks` `Array(Enum8)` | the checks that ran. A count that belongs to a check that did not run is `NULL`, not 0. |
| findings | the counts below | each count has one class: corruption, read failure, or information |

There is no `status` field and no "clean" flag: `Clean` hid a check that did not run, and `Partial` could not coexist with `Findings`.

`checks` is `Array(Enum8)` with these values:

| Value | Runs | Fields it fills |
|---|---|---|
| `RefLogs` = 1 | always | ref-log walk of every namespace in scope |
| `Reachability` = 2 | always | reachable, missing and unreachable objects |
| `GCMetadata` = 3 | always | decode of the adopted seal and its runs |
| `IntentListing` = 4 | a scan of the whole pool, not `--namespace` (`CAS/Tools/CasFsck.h:161-164`) | the intent counts from the listing |
| `IntentVerification` = 5 | `--verify-intents` | the three `intents_*` verdicts |
| `PendingDeletes` = 6 | a scan of the whole pool (inference) | the four `blobs_pending_delete_*` and `blobs_present_after_delete` counts |
| `StaleReferences` = 7 | `--detail` only (`CasFsck.h:152-156`); never in SQL | `blobs_with_stale_references`, `stale_reference_findings_resolved` |
| `NamespaceCleanup` = 8 | always | the `namespace*_pending_cleanup` and `namespaces_creating_*` counts |
| `LegacyMarkers` = 9 | a scan of the whole pool | the `legacy_markers*` counts |

Naming rule (R4.5): a field reuses the name of a pool statistic only when population, cut and byte definition are the same. `fsck` reads committed refs at its own time (`CAS/Tools/CasFsck.cpp:1228`, `:1285`); GC's statistics describe the adopted GC state, which also has unfinished parts. So no `fsck` total has a statistic's name: `blobs_reachable` is not `CASBlobsReferenced`. The first draft added five fields so that `fsck` could write the statistics baseline; they are gone with that idea (spec, "Not in version 1").

| # | Field | Type | Check | Class | Old summary key | Old SQL column |
|---|---|---|---|---|---|---|
| 1 | `disk_name` | `String` |  | identity |  |  |
| 2 | `is_complete` | `UInt8` |  | completeness | `partial`, inverted | none |
| 3 | `incomplete_reason` | `String` |  | completeness | `reason` | none |
| 4 | `checks` | `Array(Enum8)` |  | coverage | `intents_verified`, as the value `IntentVerification` | none |
| 5 | `objects_reachable` | `UInt64` | `Reachability` | information | `reachable` | `reachable` |
| 6 | `objects_missing` | `UInt64` | `Reachability` | corruption | `dangling` | `dangling` |
| 7 | `objects_unreachable` | `UInt64` | `Reachability` | information | `unreachable` | `unreachable` |
| 8 | `blobs_unreachable_pending_delete` | `UInt64` | `Reachability` | information | `pending_gc` | `pending_gc` |
| 9 | `blobs_unreachable_awaiting_gc` | `UInt64` | `Reachability` | information | `awaiting_gc` | `awaiting_gc` |
| 10 | `blobs_unreachable_unaccounted` | `UInt64` | `Reachability` | information | `unaccounted` | `unaccounted` |
| 11 | `blobs_with_stale_references` | `Nullable(UInt64)` | `StaleReferences` | corruption | `stale_edge` | `stale_edge` |
| 12 | `stale_reference_findings_resolved` | `Nullable(UInt64)` | `StaleReferences` | information | `stale_edge_superseded` | none |
| 13 | `gc_metadata_objects_corrupted` | `UInt64` | `GCMetadata` | corruption | `corrupted_runs` | `corrupted_runs` |
| 14 | `namespaces_with_broken_ref_logs` | `UInt64` | `RefLogs` | corruption | `chain_broken` | `chain_broken` |
| 15 | `namespaces_unchecked` | `UInt64` | `RefLogs` | coverage: the walk proved nothing about them | `unchecked` | `unchecked` |
| 16 | `objects_unattributed` | `UInt64` | `RefLogs` | corruption | `lifeless_keys` | `lifeless_keys` |
| 17 | `intents` | `Nullable(UInt64)` | `IntentListing` | information | `intents_listed` | `intents_listed` |
| 18 | `intents_matching_blob_version` | `Nullable(UInt64)` | `IntentVerification` | information | `intent_current` | none |
| 19 | `intents_for_replaced_blobs` | `Nullable(UInt64)` | `IntentVerification` | information | `intent_replaced` | none |
| 20 | `intents_for_absent_blobs` | `Nullable(UInt64)` | `IntentVerification` | information | `intent_body_gone` | none |
| 21 | `intents_malformed` | `Nullable(UInt64)` | `IntentListing` | corruption | `intent_malformed` | `intent_malformed` |
| 22 | `verification_read_failures` | `UInt64` | any | read failure | `intent_unread` | `intent_unread` |
| 23 | `first_read_error_code` | `Int32` | any | read failure: code of the first one; 0: none | `intent_unread_reason` (text only) | none |
| 24 | `first_read_error` | `String` | any | read failure: message of the first one | `intent_unread_reason` | none |
| 25 | `blobs_pending_delete_present_without_intent` | `Nullable(UInt64)` | `PendingDeletes` | corruption | `pending_without_intent` | `pending_without_intent` |
| 26 | `blobs_pending_delete_absent_without_intent` | `Nullable(UInt64)` | `PendingDeletes` | information | `pending_intent_absent` | `pending_intent_absent` |
| 27 | `blobs_pending_delete_with_invalid_version` | `Nullable(UInt64)` | `PendingDeletes` | information | `pending_token_rejected` | `pending_token_rejected` |
| 28 | `blobs_present_after_delete` | `Nullable(UInt64)` | `PendingDeletes` | information | `standing_present` | `standing_present` |
| 29 | `legacy_markers` | `Nullable(UInt64)` | `LegacyMarkers` | information | `legacy_marker` | `legacy_marker` |
| 30 | `legacy_markers_deleted` | `Nullable(UInt64)` | `LegacyMarkers` | information | `legacy_markers_deleted` | none |
| 31 | `legacy_markers_changed` | `Nullable(UInt64)` | `LegacyMarkers` | information | `legacy_markers_changed` | none |
| 32 | `namespace_objects_pending_cleanup` | `UInt64` | `NamespaceCleanup` | information | `janitor_pending` | `namespace_janitor_pending` |
| 33 | `namespace_objects_pending_cleanup_bytes` | `UInt64` | `NamespaceCleanup` | information | `janitor_pending_bytes` | `namespace_janitor_pending_bytes` |
| 34 | `namespaces_pending_cleanup` | `UInt64` | `NamespaceCleanup` | information | `janitor_pending_lives` | `namespace_janitor_pending_lives` |
| 35 | `namespaces_creating_stalled` | `UInt64` | `NamespaceCleanup` | information | `stalled_creating` | none |
| 36 | `namespaces_creating_unproven` | `UInt64` | `NamespaceCleanup` | information | `creating_unproven` | none |
| 37 | `ref_log_records_checked` | `UInt64` | `RefLogs` | information | `ref_records_walked` | `ref_records_walked` |
| 38 | `listed_stored_bytes` | `UInt64` | `Reachability` | information | `physical_bytes` | `physical_bytes` |
| 39 | `reachable_payload_bytes` | `UInt64` | `Reachability` | information | `referenced_logical_bytes` | `referenced_logical_bytes` |
| 40 | `blobs_reachable` | `UInt64` | `Reachability` | information | `distinct_blobs` | `distinct_blobs` |
| 41 | `blob_references_reachable` | `UInt64` | `Reachability` | information | `total_blob_refs` | `total_blob_refs` |
| 42 | `deduplication_ratio` | `Nullable(Float64)` | `Reachability` | information | `dedup_ratio` | none |

Notes:

- `objects_unreachable` is the sum of the three `blobs_unreachable_*` classes and manifest debris (`CasFsck.h:146-148`); `blobs_unreachable_unaccounted` also counts keys under `blobs/` that are no blob key.
- The two "without intent" fields differ by the body. `blobs_pending_delete_present_without_intent`: the blob is scheduled for deletion, has no intent, and its body is present; GC would delete it without warning a writer (`programs/disks/CommandFsck.cpp:277-282`). Corruption. `blobs_pending_delete_absent_without_intent`: the same, but the body is gone or replaced; nothing is at risk (`CommandFsck.cpp:150-153`). Information.
- `verification_read_failures` counts failed reads of an intent or its body, and a GC state that could not be read (`CasFsck.h:169-172`). It is not corruption. `first_read_error_code` and `first_read_error` keep the first failure; today only a shortened text is kept (`CasFsck.h:173`).
- `reachable_payload_bytes` adds the sizes of blob files only; inline files are not in it (`CasFsck.cpp:1285-1292`). It is not comparable with `CASOwnedPayloadBytes`, which has both.
- `deduplication_ratio` is `NULL` when no reachable blob was seen, as the asynchronous metric is absent then. Today the tool prints 0 (`CasFsck.h:254`).
- `listed_stored_bytes` mixes blobs, manifests and intents (`CasFsck.cpp:581-1941`, six sites). UX finding 11 asks for its definition. No metric gives the split by kind.
- The text of the findings names invariants today (`INV-NO-LOSS violation`, `INV-1`). The new texts use plain words (UX finding 13).

### E.5 Error code for integrity findings {#e-error-code}

Decision of the spec (R4.4): the existing `CORRUPTED_DATA` (246), for established corruption only.

| Candidate | Fit |
|---|---|
| `CORRUPTED_DATA` (246) | Fits. `cas-gc-dryrun` already fails with it for the fact that `fsck` counts as `gc_metadata_objects_corrupted`; GC rounds fail with it on corrupt bookkeeping; the orphan sweep and the manifest reader use it. |
| `CHECKSUM_DOESNT_MATCH` (40), `POTENTIALLY_BROKEN_DATA_PART` (740), `BROKEN_PROJECTION` (713) | No: they name a part or a checksum. |
| a new `CAS_INTEGRITY_FINDING` | Not needed. It would add a line to the upstream-shared `ErrorCodes.cpp`. |

What the exit status and the error code tell a script:

| Process exit status | Error code of the `error` line | Meaning |
|---|---|---|
| 0 | none | the checks in `checks` ran to the end and found no corruption |
| 1 | `CORRUPTED_DATA` (246) | damage is established; the `summary` line has the counts |
| 1 | any other code | the command could not check everything: bad arguments, a failed read, the deadline, or a stop. No statement about damage. |

The first draft made `intent_unread` a hard finding in the field list, `CORRUPTED_DATA` in one section and `ABORTED` in another. It is a read failure: row 3 of the exit table, with the code of the failed read.

## Appendix F: backlog {#appendix-f}

Source: `BACKLOG-AND-UX.md`. It lists 148 observability tasks: 106 `To Do`, 1 `In Prog`, 6 `Draft`, 35 `Done`. The table has the 113 that are not `Done`.

"Closed by" names the step of the spec's order of work in draft 5:

| Step | Contains |
|---|---|
| 1 | the D9 commits |
| 2 | round thread group, group snapshots, phase boundaries, phase failure capture; the scheduler state struct |
| 3 | every new event name: object events, request cells, the two families, and the new names of renamed events, next to the old ones |
| 4 | `cas_gc_log` and `cas_log` in full (each table rotates once), `SYSTEM CAS GC RUN` |
| 5 | removal of the old event names, `cas_mounts.disk_name`; `CASGCStuckRemovals` stays until step 7 |
| 6 | `system.cas_gc`, local columns |
| 7 | the statistics object and its adoption; round-derived values and reducer counts; follower columns of `system.cas_gc`; then per-life manifest sums; `CASFsck*` metrics |
| 8 | `fsck`, tools |

A step closes the surface part of a task; "partly" in the note says what stays open.

### F.1 Open tasks {#f-tasks}

| Task | Status | Title | Closed by | Note |
|---|---|---|---|---|
| CAS-169 | To Do | Count throttled CAS writes by object class | step 3 | label `outcome` = `throttled` of `cas_requests_total`, by `object`; the classifier for it is new |
| CAS-2 | To Do | Audit CAS counters against operator and diagnostic needs | step 3, 5 | Appendix A is the inventory; the fates are the proposed changes |
| CAS-2.1 | To Do | Resolve unreachable CAS server request counters | step 3, 5 | the four `CASServerRoot*Requests` cells count requests under `gc/server-roots/` from step 3; the 11 dead `CASServer*` events and the 6 `CompareSwap` events go in step 5 |
| CAS-29.11 | To Do | Verify GC outcome counters beyond the old 5,000-entry cap | out of scope | a test of existing counters, no surface change |
| CAS-299 | To Do | Count S3 requests that fail after retries | step 3 | `outcome` = `unknown` and `refused` of the family; `CASWritesGivenUp` for the final failure |
| CAS-123 | To Do | Show relink confirmation outcomes on the receiver | step 3 | partly: `cas_relink_confirmations_total` counts on the answering server; counting on the receiver is not designed |
| CAS-170.3 | To Do | Make relink refusal counters easier to act on | step 3, 5 | seven events become `CASRelinkConfirmationsUnknown`; the reason is the `reason` label of the family |
| CAS-249 | To Do | Explain when a relink confirmation cannot find a resident table | step 3 | partly: `reason` = `table_not_loaded` counts the answers that are not counted today; the text of the answer is not designed |
| CAS-289.4 | To Do | Expose CAS disk lifecycle counts | out of scope | R1 now allows `CurrentMetrics` for exact gauges changed at lifecycle transitions, so the task no longer contradicts the spec; no such metric is designed here |
| CAS-356 | To Do | Update soak and Grafana to use current lease counters | step 5 | soak readers change with the renames; the Grafana part is out of scope (dashboards) |
| CAS-76 | To Do | Stop counting expected S3 answers (412, 404) as S3_ERROR | out of scope | changes shared S3 code; the family separates `conflict`, `exists` and `miss` from failures |
| CAS-43 | To Do | Decide whether to count writer races with GC | out of scope | a decision task; no signal is designed |
| CAS-552 | To Do | Record completed GC cleanup pages when a later page fails | step 2, 4 | the open phase is recorded at the catch boundary (step 2), and each looping phase sets its keys after every completed chunk, so the row of a failed phase has the completed pages (Appendix C.3, "Completed work of a failed phase") |
| CAS-595 | To Do | Measure the CAS manifest decode cache on a stand and decide its default size | out of scope | a measurement; `CASManifestDecodeCacheHits`, `Misses`, `Evictions` stay for it |
| CAS-290 | To Do | Reduce the volume of CAS audit logs | step 4 | per-edge rows become one manifest row; three condemn rows become `BlobCondemn`; at most 1000 manifest rows per namespace and round, then one `GCManifestBatch` row; successful `RefResolve` rows go |
| CAS-135 | To Do | Attribute GC worker requests to their phases | step 2 |  |
| CAS-291 | To Do | Make CAS system tables easier to understand | step 4, 5 | `cas_gc_log` and `cas_log`; `cas_mounts` only gets `disk_name` |
| CAS-142 | To Do | Record refused GC rebuilds and prevent attempt reuse | step 4, 8 | `GCStateRebuild` with `status` = `Failed` for a refusal; attempt-name reuse is out of scope |
| CAS-229 | To Do | Measure idle CAS log overhead without a CAS disk | out of scope | a measurement |
| CAS-51 | To Do | Skip the audit sink when CAS logging is disabled | out of scope | an emitter optimization, no surface change |
| CAS-7 | To Do | Test manifest-delete audit counts | step 4 | test: `manifests_deleted` equals the `ManifestDelete` rows with `Ok` or `Skipped` |
| CAS-8 | To Do | Stamp CAS audit events with the emitting thread and time | step 4 | standard columns `thread_id`, `thread_name`, `query_id`, stamped when the event is made |
| DRAFT-27 | Draft | Decide whether committed-ref writes and removal-mark repoints get their own... | out of scope | a blob envelope format question |
| CAS-1.2 | To Do | Show whether local garbage collection is running, stopped, or disabled | step 6 | `system.cas_gc`.`state`; the `CurrentMetrics` part is allowed by R1 and not designed here |
| CAS-410 | To Do | Show the pool reader generation and audit irreversible migration | out of scope | pool format generation has no surface in the spec |
| CAS-68 | To Do | List wedged reference lanes in a system table | out of scope | a new per-namespace table; the spec gives the count only (`CASNamespacesRefLogBlocked`) |
| CAS-159 | To Do | Show mount listing failures in `system.cas_mounts` | out of scope | `system.cas_mounts` is not redesigned by the spec |
| CAS-421 | To Do | Show and document when CAS permits packed parts | out of scope | part format choice, not a CAS observability surface |
| DRAFT-1 | Draft | Decide whether CAS needs `system.*` views for per-part, per-ref and blob re... | out of scope | new per-part and per-ref views |
| CAS-141 | To Do | Repair undecodable GC state and explain the refusal | out of scope | a recovery path |
| CAS-502 | To Do | Speed up fsck on pools with many objects | out of scope | performance of `fsck` |
| CAS-506 | To Do | Make GC rebuild usable on a stopped pool | out of scope | a new offline mode; if it removes `SYSTEM CAS GC REBUILD`, Appendix E loses that row |
| CAS-124 | To Do | Report referenced blobs with the wrong stored size | out of scope | a new `fsck` check |
| CAS-133 | To Do | Identify the GC leader on follower results | step 6, 7 | `leader_gc_id` in step 6; `leader_server_root_id` from the statistics object in step 7. The `SYSTEM CAS GC RUN` row does not name the leader |
| CAS-139 | To Do | Show manifest bodies missing from the catalog | out of scope | a new `fsck` discovery |
| CAS-140 | To Do | Let fsck finish a complete scan of large pools | out of scope | scan mechanics of `fsck` |
| CAS-296 | To Do | Complete and document the `SYSTEM CAS` command set | step 8 |  |
| CAS-296.1 | To Do | Add `SYSTEM CAS MOUNT` and `SYSTEM CAS UNMOUNT` | out of scope | new statements; needs the disk lifecycle design |
| CAS-296.2 | To Do | Give operators one reference for SYSTEM CAS commands | step 8 |  |
| CAS-32 | To Do | Provide a safe repair path for damaged CAS checkpoints | out of scope | a repair path |
| CAS-34 | To Do | Show stranded GC generations in fsck | out of scope | a new `fsck` inventory |
| CAS-55 | To Do | Make SQL fsck respect cancellation and deadlines | out of scope | cancellation behavior; Appendix E notes that SQL `FSCK` has no bound |
| CAS-56 | To Do | Give operators a way to diagnose and repair damaged CAS objects | out of scope | diagnose and repair procedures |
| CAS-56.1 | To Do | Identify the exact damaged CAS control object | step 4 | partly: `object_key`, `error_code` and `reason` on `ManifestRead` and `BlobHeaderInvalid`; control objects are not covered |
| CAS-56.2 | To Do | Inspect a pool when its metadata is damaged | out of scope | a new open mode |
| CAS-118 | To Do | Keep fsck exit-code help consistent with the code | step 8 | one exit table (Appendix E.3); `stale_edge` fails the tool when its check ran |
| CAS-120 | To Do | Account for probe objects left by interrupted mounts | out of scope | a new `fsck` class |
| CAS-264 | To Do | Reclaim and report stale S3 staging objects | out of scope | new reclaim work |
| CAS-314 | To Do | Correct the S31 garbage collection preview description | out of scope | soak scenario text |
| CAS-37 | To Do | Identify objects retained by a lost server’s frozen build floor | out of scope | a new `fsck` class |
| CAS-457 | To Do | Avoid false fsck chain errors during namespace cleanup | out of scope | correctness of an `fsck` check |
| CAS-522 | To Do | Report a manifest that cannot be read during fsck | out of scope | a new `fsck` finding |
| CAS-57 | To Do | Decode all live CAS object formats in cas-inspect | step 7 | only the statistics object gets a decoder; the other formats are out of scope |
| CAS-63 | To Do | Update fsck soak helper timeouts and labels | step 8 | the soak parser follows the new field names |
| CAS-73 | To Do | Report .meta object count and bytes separately from blob bodies in SYSTE... | out of scope | legacy `.meta` objects; `legacy_markers` already counts them |
| CAS-9 | To Do | Show which fsck checks ran | step 8 | the `checks` field and `NULL` for a count whose check did not run |
| DRAFT-54 | Draft | Report in fsck detail why each object is kept or eligible: reachable-via, s... | out of scope | new `fsck` detail |
| DRAFT-7 | Draft | Decide how to make the fsck exit set and SQL row fail a test when a hard fi... | step 8 | one field list for both surfaces; the corruption class of a field decides the exit |
| CAS-1 | To Do | Make per-disk garbage collection health clear to operators | step 6, 7 |  |
| CAS-1.3 | To Do | Show a durable garbage collection backlog after restart | step 7 | `blobs_pending_delete` from the adopted seal, published through the statistics object |
| CAS-134 | To Do | Show progress and account for time in GC rounds | step 2, 6 | phase boundaries in step 2; progress in step 6; the time between phases is still not a row |
| CAS-304 | To Do | Run garbage collection once per pool when a cache wraps a CAS disk | out of scope | scheduler behavior; the metrics and `disk_name` use the base CAS disk, so a wrapper adds no second key |
| CAS-476 | To Do | Measure long GC rounds and outcome-log memory use | out of scope | a measurement |
| CAS-126 | To Do | Pace repeated GC failures and identify full storage | out of scope | pacing; `last_error_code` in `system.cas_gc` shows a full store |
| CAS-311 | To Do | Show stale writer bindings on the GC leader | out of scope | a new signal |
| CAS-107 | To Do | Give operators a measured model for GC capacity and costs | out of scope | sizing guidance |
| CAS-289.6 | To Do | Show pool inventory and reused blob sizes | step 3, 7 | `CASBlobsReusedBytes` in step 3; referenced blobs, references and owned manifests in step 7; objects present only through the `CASFsck*` metrics |
| CAS-11 | To Do | Report object-class bytes and bytes reclaimed by GC | step 3, 7 | partly: `CASBlobsDeletedBytes` in step 3; `CASManifestsOwnedBytes`, `CASGCSealAndRunsBytes` and `CASBlobsPendingDeleteBytes` in step 7. Stored bytes of blobs and ref objects are derived by nothing; `fsck` gives one mixed total |
| CAS-3 | To Do | Make terminal CAS mount failures visible to operators | step 5 | the terminal signals stay as `CASDisksIdentityLost`, `CASDisksVanished`, `CASMountExclusivityViolations`; remedies are docs of step 5 |
| CAS-150 | In Prog | Log each mount fence and self-remount timeline | step 4 | partly: `MountLeaseRenew` and `MountRemount` rows carry `reason`, `reason_code`, `attempts`, `duration_microseconds`; the text-log timeline is out of scope |
| CAS-168 | To Do | Reduce retryable S3 status log noise | out of scope | log levels in shared S3 code |
| CAS-175 | To Do | Quiet expected S3 cancellation messages | out of scope | log levels in shared S3 code |
| CAS-29.14 | To Do | Complete the GC round summary in the text log | step 4 | the `GC round finished` line uses the column names |
| CAS-315 | To Do | Avoid false corruption alarms during GC view replay | out of scope | classification of a read error |
| CAS-341 | To Do | Preserve the original error when CAS reads give up | out of scope | error propagation |
| CAS-353 | To Do | Clarify lease write refusals after slow renewals | out of scope | error text |
| DRAFT-32 | Draft | Decide whether CAS names AWS `409 ConditionalRequestConflict` as its own co... | out of scope | error classification |
| CAS-263 | To Do | Warn operators before a ref table reaches its size limit | out of scope | a new per-table signal |
| CAS-372 | To Do | Report lost GC leadership clearly and account for late artifacts | out of scope | error text and artifact accounting |
| CAS-446 | To Do | Clarify lease-related write failures after process stalls | out of scope | error text |
| CAS-496 | To Do | Avoid misleading error logs after a GC leader loses authority | out of scope | log level |
| CAS-50 | To Do | Show the cause of failed CAS requests | out of scope | error text |
| CAS-547 | To Do | Preserve store errors when GC rebuild reads a fold seal | out of scope | error classification |
| CAS-66 | To Do | Apply CAS settings when configuration is reloaded | out of scope | settings reload |
| CAS-187 | To Do | Make resolved CAS writes distinguish proof from authorship | out of scope | types and docs |
| CAS-219 | To Do | Keep bounded CAS information logs from soak runs | out of scope | soak log retention |
| CAS-231 | To Do | Classify S3 conflicts without matching message text | out of scope | error classification |
| CAS-244 | To Do | Explain archived-object errors on CAS reads | out of scope | error text |
| CAS-269 | To Do | Limit GC shard counts and warn about ignored settings | out of scope | settings validation |
| CAS-401 | To Do | Pass blob publication attempt numbers to the HTTP client | out of scope | HTTP client argument |
| CAS-427 | To Do | Stop retrying permanent CAS self-remount refusals | out of scope | retry behavior |
| CAS-526 | To Do | Report zstd allocation failures as memory errors | out of scope | error code of an allocation failure |
| CAS-550 | To Do | Report local allocation failures as memory errors | out of scope | error code of an allocation failure |
| CAS-551 | To Do | Report stopped GC janitor cursor writes accurately | out of scope | round result on a stopped write |
| CAS-557 | To Do | Keep the original error when a GC drain loses its authority check | out of scope | error propagation |
| CAS-558 | To Do | Preserve the specific recovery error during shutdown | out of scope | error propagation |
| CAS-576 | To Do | Reduce repeated upload failure logs | out of scope | text log volume |
| CAS-586 | To Do | Record a failed part log row when a staged upload stops | out of scope | `system.part_log` |
| CAS-67 | To Do | Warn when a removed CAS disk still holds its lease | out of scope | a warning in the text log |
| DRAFT-25 | Draft | Decide whether an unattributed write needs its own signal or CAS_WRITE_UNA... | out of scope | an error code question |
| CAS-4 | To Do | Document usable garbage collection alerts and fill signal gaps | step 6, 7 | the signals; the alert mapping is docs of step 7 |
| CAS-517 | To Do | Document actions for five CAS fsck findings | step 8 | docs of the `fsck` fields |
| CAS-56.4 | To Do | Write safe recovery guidance for a damaged CAS object | out of scope | recovery guidance |
| CAS-564 | To Do | Correct misleading CAS stop, retry and GC documentation | out of scope | docs of behavior, not of a surface in the spec |
| CAS-289 | To Do | Provide CAS dashboards and alerts | out of scope | dashboards and alert rules are non-goals |
| CAS-289.1 | To Do | Build the CAS Grafana dashboard | out of scope | dashboards |
| CAS-289.2 | To Do | Add actionable CAS alert rules | out of scope | alert rules |
| CAS-321.2 | To Do | Collect CAS diagnostics from timed-out CI shards | out of scope | CI diagnostics |
| CAS-289.3 | To Do | Add dashboard panels when CAS signals exist | out of scope | dashboards |
| CAS-289.5 | To Do | Test dashboard warning tiles with injected faults | out of scope | dashboards |
| CAS-588 | To Do | Export CAS diagnostics from CI jobs | out of scope | CI diagnostics |
| CAS-85 | To Do | Collect CAS garbage collection logs from CI runs | out of scope | CI diagnostics |
| CAS-537 | To Do | Capture evidence that GC keeps up in soak runs | out of scope | soak evidence |

### F.2 UX findings without a task {#f-ux}

The eleven groups of part 3 of `BACKLOG-AND-UX.md`, and the asks of section 6 of the study.

| # | Finding | Closed by | Note |
|---|---|---|---|
| 1 | Pool status visible from any server | steps 6, 7 | `system.cas_gc` and the pool metrics, read on any server from the adopted statistics object |
| 1 | A "health in 5 minutes" page | step 7 | docs of the metrics; thresholds need stand data |
| 4 | Age of the oldest garbage | step 7 | in rounds only: `CASOldestUnconfirmedDeleteAgeRounds` (Appendix D.3) |
| 5 | Effective disk settings in SQL; rounds every 10 s against a documented 60 s | out of scope | no settings surface in the spec |
| 6 | GC headroom: delete rate against garbage rate | steps 3, 5 | the inputs are `CASBlobsCondemned` and `CASBlobsDeleted`, with bytes; the ratio is a dashboard matter |
| 7 | Request breakdown by purpose; "Root" undefined | steps 2, 3 | per query and per phase by kind of object and request: the 33 cells in `ProfileEvents`. `Ref` replaces "Root". Closed; the first draft could not give both at once |
| 7 | `blob_storage_log` rows for deletes have size `UINT64_MAX` | out of scope | shared code |
| 8 | A "looks bad, is normal" list | step 4 | partly: `status` separates `Skipped` and `Conflict` from `Failed`; `BuildAbort` on a good `ATTACH PART` has `status` = `Ok`. The list itself is docs. |
| 9 | Reference of every event type and outcome | step 4 | Appendix B.3 and B.4 are the reference; the enum makes the docs and the table agree |
| 10 | A namespace event on `DROP TABLE` | step 4 | `NamespaceRemove` exists for member removal only; emitting it for a dropped table is a new site, asked by the study |
| 10 | `object_hash` holds a non-hash; `blob_put` has no part name | step 4 | `manifest_id`, `blob_hash`; `BlobWrite` gets `build_id`, which joins to `BuildStart`.`ref_name` |
| 10 | The GC half of a part's history is on the leader only | out of scope | `system.cas_log` is per server; query it with `clusterAllReplicas` |
| 11 | Byte columns undefined | steps 4, 7, 8 | `payload_bytes` and `stored_bytes` are separate columns; every metric and field says which |
| 11 | Per-table physical, logical and shared bytes | out of scope | the statistics object keeps sums of owned manifests per namespace life; the spec publishes pool sums only. `cas-inspect` of the object shows the lives |
| 11 | `system.disks` shows `UINT64_MAX` space | out of scope | upstream disk interface |
| 12 | SQL and tool `fsck` field parity | step 8 | one list of 42 fields |
| 12 | A mistyped argument prints a stack | out of scope | `clickhouse-disks` shared code |
| 13 | Invariant tags in `fsck` text | step 8 | plain words |
| 5b | 211 undocumented names | steps 3 to 8 | each surface is documented where it changes: 88 events, 145 phase keys, 36 event types, 43 metrics |
| 16 | `cas_mounts`: which columns are local; `started_at` | out of scope | the spec changes `system.cas_mounts` only by `disk` to `disk_name` (step 5) |
| 17 | Broken doc links | out of scope | docs outside the changed surfaces |
| 18 | `SYSTEM ... FORMAT` is a syntax error; `Enum8` typo returns 0 rows | out of scope | parser and type behavior |
| s6 | SQL view of namespace states | step 7 | counts by state only (`CASNamespacesLive`, `Creating`, `Removing`, `StuckRemoving`, `Held`); no per-namespace view |
| s6 | SQL `FSCK` with the detail of the tool | out of scope | the fields match (step 8); detail rows stay tool-only |
| s6 | Baseline values of a healthy pool; a symptom-to-action runbook | out of scope | docs that need stand data |

### F.3 Counts {#f-counts}

All 113 open tasks:

| Closed by | Tasks |
|---|---|
| step 1 | 0 |
| step 2 | 3 |
| step 3 | 9 |
| step 4 | 9 |
| step 5 | 6 |
| step 6 | 5 |
| step 7 | 7 |
| step 8 | 8 |
| at least one step | 35 |
| out of scope | 78 |

A task with two steps counts in both rows. Of the 106 `To Do` tasks: 33 by a step, 73 out of scope.

No task contradicts the spec: R1 has `CurrentMetrics` as a home for exact gauges changed at lifecycle transitions, which is what CAS-289.4 and one sentence of CAS-1.2 ask for. Neither metric is designed here.

## Appendix G: readers {#appendix-g}

The names every reader must change are in `2026-12-03-cas-observability-remap.tsv`, next to this file: 811 rows, generated from Appendices A to E. Columns: `surface`, `old`, `new`, `new_location`, `step`, `note`. `step` is the step of draft 5's order of work that removes or changes the old name; a note says when the new name exists earlier. A row whose `new` is an event has `new_location` `system.events`; the label values of a family, where the old name had a split, are in `note` after `family:`.

| `surface` | Rows | Step | What has a row |
|---|---|---|---|
| `event` | 212 | 5; 7 for `CASGCStuckRemovals` | every event except the 4 kept unchanged. A new or renamed event exists from step 3 |
| `async_metric` | 4 | 7 | the four `CASGC*_<disk>` metrics |
| `current_metric` | 0 |  | the appendices change no `CurrentMetrics` name |
| `cas_log.column` | 7 | 4 | removed, renamed and split columns |
| `cas_log.event_type` | 56 | 4 | every old type |
| `cas_log.status` | 72 | 4 | 69 (old type, old word) pairs, written `type/word`, and 3 words that only the column comment lists |
| `cas_log.detail_key` | 70 | 4 | every key |
| `cas_gc_log.column` | 21 | 4 | the changed columns, the redefined `round`, and the 2 renamed values of `event_type` |
| `cas_gc_log.status` | 5 | 4 | the 5 renamed values; `Deferred` and `Aborted` keep their name |
| `cas_gc_log.phase` | 18 | 4 | every phase |
| `cas_gc_log.phase_key` | 157 | 4 | 40 removed and 117 renamed keys, written `phase.key`; 17 keys keep their name |
| `cas_mounts.column` | 1 | 5 | `disk` |
| `statement.column` | 66 | 4, 8 | `GC RUN` 23 (step 4), `GC REBUILD` 10, `FSCK` 28, `DROP POOL MEMBER` 5 (step 8) |
| `tool.field` | 122 | 8 | `cas-fsck` 37 fields and 22 class words, `cas-gc-dryrun` 10, `cas-gc-rebuild` 8, `cas-drop-member` 6, `cas-migrate-pool` 7, `cas-inspect` 32 (E.3) |

Against the first draft the old names are the same, plus the `cas-inspect` fields; what they map to changed. The counts of files and distinct old names per reader group (G.1, G.2) are unchanged and do not include the `cas-inspect` fields.

### G.1 Size of each update {#g-sizes}

How names were matched, per file:

- Events and asynchronous metrics: the exact identifier.
- `cas_log` types and phases: the old name in quotes or backticks; in C++ also `CasEventType::<Name>`.
- Outcome words: a quoted old word on a line that says `outcome`; in a Markdown file that names `cas_log`, any backticked old word.
- `detail` keys and phase keys: `detail['key']`, `phase_metrics['key']` and the C++ forms `.at("key")`, `.find("key")`; in Markdown that names `phase_metrics`, any backticked key.
- Columns and fields with a distinctive name (`entries_condemned`, `pending_gc`, ...): the identifier. Generic names (`outcome`, `token`, `generation`, `detail`, `anomalies`) count only in a file that names the table.
- So the generic-name counts are upper bounds and the rest are lower bounds: a name built at run time is not seen.

| Reader group | Tree | Files | Files with an old name | Distinct old names |
|---|---|---|---|---|
| `src/Disks/tests` | `8a212b543b62` | 218 | 73 | 301 |
| `tests/queries` | `8a212b543b62` | 30781 | 27 | 55 |
| `tests/integration` | `8a212b543b62` | 5214 | 18 | 88 |
| `docs/en` | `8a212b543b62` | 38 | 16 | 456 |
| `utils/ca-soak` | `master` working tree | 610 | 95 | 212 |
| `utils/cas-yardstick` | `master` working tree | 45 | 11 | 17 |
| `cas/` | regression `7ddcb41` | 716 | 129 | 302 |

Distinct old names by surface:

| Reader group | Events | Async metrics | `cas_log` types | Outcome words | `detail` keys | `cas_log` columns | `cas_gc_log` columns | `cas_gc_log` outcomes | Phases | Phase keys | Statement columns | `fsck` fields |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `src/Disks/tests` | 123 | 0 | 39 | 15 | 28 | 5 | 11 | 0 | 18 | 21 | 9 | 32 |
| `tests/queries` | 16 | 1 | 7 | 0 | 1 | 3 | 11 | 0 | 4 | 1 | 4 | 7 |
| `tests/integration` | 25 | 0 | 12 | 2 | 5 | 6 | 8 | 1 | 6 | 6 | 8 | 9 |
| `docs/en` | 209 | 1 | 22 | 26 | 12 | 7 | 18 | 2 | 18 | 107 | 8 | 26 |
| `utils/ca-soak` | 93 | 0 | 34 | 3 | 2 | 7 | 17 | 3 | 18 | 5 | 3 | 27 |
| `utils/cas-yardstick` | 10 | 0 | 0 | 0 | 0 | 0 | 5 | 2 | 0 | 0 | 0 | 0 |
| `regression `cas/`` | 176 | 0 | 34 | 9 | 1 | 7 | 15 | 0 | 17 | 12 | 14 | 17 |

Reading the table:

- `src/Disks/tests` is the largest code update: 73 files and 301 names. It also reads `CasEventType::` enum names and struct fields, which change with the surface.
- `docs/en` in this tree has 38 files; 16 of them carry 456 old names. One page lists every event.
- `tests/queries` and `tests/integration` are small: 45 files together.
- `utils/ca-soak` counts every file of the working tree, including run notes and reference data.
- 129 regression files use a name that changes, by the matching above.

### G.2 Regression suite: names that change {#g-regression-names}

Suite: https://github.com/Altinity/clickHouse-regression at `7ddcb41`, directory `cas/`, read from a local clone and not modified. 716 files; 129 use an old name: 74 code files (39 in `cas/soak`, 29 in `cas/soak_tests`, 5 in `cas/tests`, 1 in `cas/requirements`) and 55 Markdown files (48 audit reports under `cas/docs`, which are dated records and need no update).

302 distinct old names; 265 are used in code, 37 only in Markdown. `cas/tests/steps/metrics.py` alone holds 172 of them in one tuple.

| Surface | Old name | Code files | Doc files | New name or home |
|---|---|---|---|---|
| event | `CASBlobPut` | 24 | 3 | `CASBlobPutRequests` |
| event | `CASBlobBodyPutAvoided` | 16 | 7 | `CASBlobsReused` |
| event | `CASRootGet` | 16 | 3 | `CASRefGetRequests` |
| event | `CASBlobPutDeduplicated` | 15 | 1 | `CASBlobPutRequests` |
| event | `CASBlobHead` | 12 | 2 | `CASBlobHeadRequests` |
| event | `CASRefNeedsRecovery` | 12 | 2 | `CASRefLogRecoveriesRequired` |
| event | `CASRootCompareSwap` | 12 | 2 | removed |
| event | `CASBlobDelete` | 9 | 2 | `CASBlobDeleteRequests` |
| event | `CASRefRecoveryStreamHole` | 9 | 2 | `CASRefLogStreamHoles` |
| event | `CASRootList` | 10 | 1 | `CASRefListRequests` |
| event | `CASBlobList` | 9 | 1 | `CASBlobListRequests` |
| event | `CASGCGet` | 8 | 2 | `CASGCStateGetRequests` |
| event | `CASGCDelete` | 8 | 1 | `CASGCStateDeleteRequests` |
| event | `CASRootCompareSwapConflict` | 8 | 1 | `CASRefPutRequests` |
| event | `CASBlobGet` | 7 | 1 | removed |
| event | `CASManifestPut` | 8 | 0 | `CASManifestPutRequests` |
| event | `CASRefAppendWedged` | 6 | 2 | `CASRefLogWritesBlocked` |
| event | `CASGCUnappliedFoldedTransactions` | 5 | 2 | `cas_gc_log`: ReduceBlobReferences / ref_transactions_unapplied; the round ends Failed with CORRUPTED_DATA |
| event | `CASRefBatchFlushes` | 6 | 1 | `CASRefLogRecordsWritten` |
| event | `CASRefBatchedMutations` | 6 | 1 | `CASRefMutationsWritten` |
| event | `CASRefLogBodyGets` | 5 | 2 | `cas_gc_log`: ReadRefChanges / ref_log_reads_used |
| event | `CASRootHead` | 6 | 1 | `CASRefHeadRequests` |
| event | `CASBlobHeadMiss` | 4 | 2 | `CASBlobHeadRequests` |
| event | `CASGCList` | 5 | 1 | `CASGCStateListRequests` |
| event | `CASGCUnmatchedRemoveDeltas` | 5 | 1 | `CASBlobReferenceRemovalsUnmatched` |
| event | `CASRefRecoveryEpochSealed` | 6 | 0 | removed |
| event | `CASGCClampSuppressedPasses` | 2 | 3 | `CASGCRoundsSuppressed` |
| event | `CASGCPut` | 4 | 1 | `CASGCStatePutRequests` |
| event | `CASPartFolderViewOversizedBypasses` | 1 | 4 | removed |
| event | `CASRefGlobalListPages` | 4 | 1 | removed |
| event | `CASGCHead` | 3 | 1 | `CASGCStateHeadRequests` |
| event | `CASGCRetiredCondemned` | 2 | 2 | `CASBlobsCondemned` |
| event | `CASRefAppendDefiniteFailure` | 3 | 1 | family {ref / put / refused} |
| event | `CASRefAppendPreAttemptRefused` | 4 | 0 | removed |
| event | `CASRefAppendUnwedged` | 3 | 1 | `CASRefLogWritesResumed` |
| event | `CASGCReadAheadHit` | 2 | 1 | `cas_gc_log`: ReadRefChanges, ReduceBlobReferences / *_reads_used minus *_reads_awaited |
| event | `CASGCReadAheadWasted` | 2 | 1 | `cas_gc_log`: ReadRefChanges, ReduceBlobReferences / *_reads_issued minus *_reads_used, *_heads_discarded |
| event | `CASPartFolderViewMisses` | 1 | 2 | `CASPartFolderCacheMisses` |
| event | `CASRefAppendSealRejected` | 3 | 0 | removed |
| event | `CASRefRecoveryStragglerAdopted` | 3 | 0 | removed |
| event | `CASRefRepoint` | 3 | 0 | `cas_log`: RefRepoint |
| event | `CASRefRollbackBestEffortDropFailed` | 1 | 2 | `CASRefRollbackRemovalsFailed` |
| event | `CASServerCompareSwap` | 1 | 2 | removed |
| event | `CASServerCompareSwapConflict` | 1 | 2 | removed |
| event | `CASServerDelete` | 1 | 2 | removed |
| event | `CASServerGet` | 1 | 2 | removed |
| event | `CASServerGetStream` | 1 | 2 | removed |
| event | `CASServerHead` | 1 | 2 | removed |
| event | `CASServerHeadMiss` | 1 | 2 | removed |
| event | `CASServerList` | 1 | 2 | removed |
| event | `CASServerOverwrite` | 1 | 2 | removed |
| event | `CASServerPut` | 1 | 2 | removed |
| event | `CASServerPutDeduplicated` | 1 | 2 | removed |
| event | `CASBlobAdoptTrusted` | 2 | 0 | `cas_log`: BlobReuse, reason = trusted through a published manifest |
| event | `CASBlobPublishAttemptFailed` | 1 | 1 | `CASBlobUploadsRetried` |
| event | `CASBlobPublishGaveUp` | 1 | 1 | `CASBlobUploadsFailed` |
| event | `CASBlobUploadFanoutBatches` | 2 | 0 | removed |
| event | `CASBlobUploadFanoutTasks` | 2 | 0 | removed |
| event | `CASConditionalWriteAttempts` | 2 | 0 | removed |
| event | `CASConditionalWriteCommitted` | 2 | 0 | removed |
| event | `CASDetachedWorkDrainTimeouts` | 1 | 1 | `CASTeardownDrainTimeouts` |
| event | `CASGCCompareSwap` | 1 | 1 | removed |
| event | `CASGCCompareSwapConflict` | 1 | 1 | `CASGCStatePutRequests` |
| event | `CASGCNamespaceCleanupLeaks` | 1 | 1 | `CASNamespaceObjectsLeaked` |
| event | `CASGCRefWalkPlansBuilt` | 2 | 0 | removed |
| event | `CASGCRetireReplaced` | 1 | 1 | `cas_log`: BlobCondemn, reason = new incarnation |
| event | `CASGCRetiredGraduated` | 2 | 0 | removed |
| event | `CASGCRetiredRedeleted` | 2 | 0 | removed |
| event | `CASGCStuckRemovals` | 1 | 1 | `cas_gc_log`: PlanFold / namespaces_stuck_removing (new key); asynchronous metric CASNamespacesStuckRemoving |
| event | `CASGCUnmatchedAdoptedParentLives` | 1 | 1 | `cas_gc_log`: PlanFold / parent_namespaces_dropped |
| event | `CASManifestGet` | 1 | 1 | `CASManifestGetRequests` |
| event | `CASManifestPutDeduplicated` | 2 | 0 | `CASManifestPutRequests` |
| event | `CASMountLeaseLost` | 1 | 1 | `CASMountLeasesLost` |
| event | `CASOwnershipConflict` | 1 | 1 | removed |
| event | `CASPartFolderViewInvalidations` | 1 | 1 | removed |
| event | `CASPartFolderViewValidationMismatches` | 1 | 1 | removed |
| event | `CASRefCleanupObjectsDeleted` | 1 | 1 | `cas_gc_log`: DeleteFoldedRefObjects / ref_objects_deleted |
| event | `CASRefEmittedEdges` | 1 | 1 | `cas_gc_log`: ReadRefChanges / blob_reference_changes_emitted |
| event | `CASRefManifestBodyFoldGets` | 1 | 1 | `cas_gc_log`: ReadRefChanges / manifest_reads_used |
| event | `CASRefMove` | 1 | 1 | `cas_log`: RefMove |
| event | `CASRefSnapshotPublishBackoff` | 2 | 0 | removed |
| event | `CASRefSnapshotPublishDispatched` | 2 | 0 | removed |
| event | `CASRelinkConfirmRefusedLaneBroken` | 2 | 0 | `CASRelinkConfirmationsUnknown` |
| event | `CASRelinkConfirmRefusedLaneWedged` | 2 | 0 | `CASRelinkConfirmationsUnknown` |
| event | `CASRelinkConfirmRefusedMountCannotSpeak` | 2 | 0 | `CASRelinkConfirmationsUnknown` |
| event | `CASRelinkConfirmRefusedRefMutationInFlight` | 2 | 0 | `CASRelinkConfirmationsUnknown` |
| event | `CASRelinkConfirmRefusedStateLockBusy` | 2 | 0 | `CASRelinkConfirmationsUnknown` |
| event | `CASRootDelete` | 1 | 1 | `CASRefDeleteRequests` |
| event | `CASBlobCompareSwap` | 1 | 0 | removed |
| event | `CASBlobCompareSwapConflict` | 1 | 0 | `CASBlobPutRequests` |
| event | `CASBlobGetStream` | 1 | 0 | removed |
| event | `CASBlobOverwrite` | 1 | 0 | `CASBlobPutRequests` |
| event | `CASBulkDeleteRequests` | 1 | 0 | `CAS<Object>DeleteRequests` |
| event | `CASConditionalWriteDefiniteFailure` | 1 | 0 | family {any object / put, compare_and_swap / refused} |
| event | `CASConditionalWriteUnresolved` | 1 | 0 | family {any object / put, compare_and_swap / unknown} |
| event | `CASDataRootVanished` | 1 | 0 | `CASDisksVanished` |
| event | `CASEventDroppedContextExpired` | 1 | 0 | `CASLogRowsDropped` |
| event | `CASGCDeadPrecommitSkipped` | 1 | 0 | `cas_gc_log`: ReadRefChanges / dead_precommits_skipped; row DeadPrecommitSkip in cas_log |
| event | `CASGCEnumerationPages` | 1 | 0 | removed |
| event | `CASGCGetStream` | 1 | 0 | `CASGCStateGetRequests` |
| event | `CASGCHeadMiss` | 1 | 0 | `CASGCStateHeadRequests` |
| event | `CASGCHeartbeatFenceOuts` | 1 | 0 | `CASMountsFencedByGC` |
| event | `CASGCOverwrite` | 1 | 0 | `CASGCStatePutRequests` |
| event | `CASGCPutDeduplicated` | 1 | 0 | `CASGCStatePutRequests` |
| event | `CASGCReadAheadMiss` | 1 | 0 | `cas_gc_log`: ReduceBlobReferences / candidate_heads_unhinted |
| event | `CASGCRebuildVirginByEnumeration` | 1 | 0 | `cas_log`: GCStateRebuild, reason = no prior baseline found by listing |
| event | `CASGCRetiredSpared` | 1 | 0 | `cas_gc_log`: column blobs_spared of the RoundFinish row; cas_log row BlobSpare |
| event | `CASGCRetiredSparedByReref` | 1 | 0 | `cas_log`: BlobSpare |
| event | `CASHotKeyCacheStarts` | 1 | 0 | removed |
| event | `CASHotKeyCacheVerdictsReread` | 1 | 0 | removed |
| event | `CASHotKeyQueueWaitMicroseconds` | 1 | 0 | `CASNamespaceCatalogQueueWaitMicroseconds` |
| event | `CASHotKeyReadStarts` | 1 | 0 | removed |
| event | `CASIdentityLost` | 1 | 0 | `CASDisksIdentityLost` |
| event | `CASManifestCompareSwap` | 1 | 0 | removed |
| event | `CASManifestCompareSwapConflict` | 1 | 0 | `CASManifestPutRequests` |
| event | `CASManifestDelete` | 1 | 0 | `CASManifestDeleteRequests` |
| event | `CASManifestGetStream` | 1 | 0 | `CASManifestGetRequests` |
| event | `CASManifestHead` | 1 | 0 | `CASManifestHeadRequests` |
| event | `CASManifestHeadMiss` | 1 | 0 | `CASManifestHeadRequests` |
| event | `CASManifestList` | 1 | 0 | `CASManifestListRequests` |
| event | `CASManifestOverwrite` | 1 | 0 | `CASManifestPutRequests` |
| event | `CASMountExclusivityViolation` | 1 | 0 | `CASMountExclusivityViolations` |
| event | `CASMountReleaseSkippedForeignOccupant` | 1 | 0 | `cas_log`: MountLeaseRenew, status = Conflict, reason = foreign writer |
| event | `CASMountRenewalAttempts` | 1 | 0 | `CASServerRootPutRequests` |
| event | `CASMountRenewalDeadlineExceeded` | 1 | 0 | `cas_log`: MountLeaseRenew, status = Failed, reason = lease deadline |
| event | `CASMountRenewalRecovered` | 1 | 0 | `cas_log`: MountLeaseRenew, status = Ok |
| event | `CASMountRenewalResolved` | 1 | 0 | `cas_log`: MountLeaseRenew, reason = committed, proved by a read |
| event | `CASMountRenewalRetries` | 1 | 0 | `cas_log`: MountLeaseRenew: column attempts |
| event | `CASOtherCompareSwap` | 1 | 0 | removed |
| event | `CASOtherCompareSwapConflict` | 1 | 0 | `CASOtherPutRequests` |
| event | `CASOtherDelete` | 1 | 0 | `CASOtherDeleteRequests` |
| event | `CASOtherGet` | 1 | 0 | `CASOtherGetRequests` |
| event | `CASOtherGetStream` | 1 | 0 | `CASOtherGetRequests` |
| event | `CASOtherHead` | 1 | 0 | `CASOtherHeadRequests` |
| event | `CASOtherHeadMiss` | 1 | 0 | `CASOtherHeadRequests` |
| event | `CASOtherList` | 1 | 0 | `CASOtherListRequests` |
| event | `CASOtherOverwrite` | 1 | 0 | `CASOtherPutRequests` |
| event | `CASOtherPut` | 1 | 0 | `CASOtherPutRequests` |
| event | `CASOtherPutDeduplicated` | 1 | 0 | `CASOtherPutRequests` |
| event | `CASPartFolderManifestGets` | 1 | 0 | removed |
| event | `CASPartFolderViewHits` | 1 | 0 | `CASPartFolderCacheHits` |
| event | `CASRefAppendOccupantUnreadable` | 1 | 0 | `CASRefLogConflictingObjectsUnreadable` |
| event | `CASRefBatchScopeCuts` | 1 | 0 | removed |
| event | `CASRefCheckpointIdenticalSkip` | 1 | 0 | removed |
| event | `CASRefCheckpointNotAdvanced` | 1 | 0 | `CASRefCheckpointsNotAdvanced` |
| event | `CASRefCheckpointPublished` | 1 | 0 | removed |
| event | `CASRefMaterializeCopy` | 1 | 0 | removed |
| event | `CASRefMaterializeInPlace` | 1 | 0 | removed |
| event | `CASRefRecoveryCancelled` | 1 | 0 | removed |
| event | `CASRefRecoveryEpochSealAdopted` | 1 | 0 | removed |
| event | `CASRefRecoveryRestarts` | 1 | 0 | removed |
| event | `CASRefRecoveryRetries` | 1 | 0 | `CASRefTableRecoveriesRetried` |
| event | `CASRefSnapshotPutBytes` | 1 | 0 | `CASRefSnapshotsWrittenBytes` |
| event | `CASRefSnapshotTailLogs` | 1 | 0 | removed |
| event | `CASRefStalePrecommitsReclaimed` | 1 | 0 | `cas_log`: PrecommitRemove, reason = stale writer |
| event | `CASRefSweepDeferred` | 1 | 0 | removed |
| event | `CASRefSweepRearmed` | 1 | 0 | removed |
| event | `CASRefTableEvictions` | 1 | 0 | `CASRefTableCacheEvictions` |
| event | `CASRemountAttempts` | 1 | 0 | `cas_log`: MountRemount (count of rows) |
| event | `CASRemountFailed` | 1 | 0 | `CASMountRemountsFailed` |
| event | `CASRemountHeldTransient` | 1 | 0 | `cas_log`: MountRemount, status = Failed, reason = pool identity not decided |
| event | `CASRemountSucceeded` | 1 | 0 | `cas_log`: MountRemount, status = Ok |
| event | `CASRequestAttempt` | 1 | 0 | removed |
| event | `CASRequestConflictPause` | 1 | 0 | family {any object / compare_and_swap / conflict} |
| event | `CASRequestConnectFailureHint` | 1 | 0 | `CASConnectFailures` |
| event | `CASRequestFenceLostPostWrite` | 1 | 0 | `CASWritesFencedAfterCommit` |
| event | `CASRequestFirstAttemptFuse` | 1 | 0 | removed |
| event | `CASRequestGaveUp` | 1 | 0 | `CASWritesGivenUp` |
| event | `CASRequestRefused` | 1 | 0 | family {any object / put, compare_and_swap / refused} |
| event | `CASRequestReissue` | 1 | 0 | `CASRequestsRetried` |
| event | `CASRequestResolveRead` | 1 | 0 | `CASWriteResolutionReads` |
| event | `CASRootGetStream` | 1 | 0 | `CASRefGetRequests` |
| event | `CASRootHeadMiss` | 1 | 0 | `CASRefHeadRequests` |
| event | `CASRootOverwrite` | 1 | 0 | `CASRefPutRequests` |
| event | `CASRootPut` | 1 | 0 | `CASRefPutRequests` |
| event | `CASRootPutDeduplicated` | 1 | 0 | `CASRefPutRequests` |
| cas_log.event_type | `blob_delete` | 6 | 3 | `BlobDelete` |
| cas_log.event_type | `read_missing` | 5 | 4 | `ManifestRead` |
| cas_log.event_type | `corrupt_dangle` | 5 | 3 | removed |
| cas_log.event_type | `dangling_access` | 5 | 3 | removed |
| cas_log.event_type | `blob_put` | 3 | 3 | `BlobWrite` |
| cas_log.event_type | `corrupt_decode` | 5 | 1 | BlobHeaderInvalid, ManifestRead |
| cas_log.event_type | `gc_recheck_verdict` | 3 | 3 | BlobDeleteSchedule, BlobSpare, BlobDelete |
| cas_log.event_type | `snap_journal_incoherent` | 5 | 1 | removed |
| cas_log.event_type | `blob_reuse_adopt` | 3 | 2 | `BlobReuse` |
| cas_log.event_type | `precommit_reclaim` | 3 | 2 | `PrecommitRemove` |
| cas_log.event_type | `precommit_removed` | 3 | 2 | `PrecommitRemove` |
| cas_log.event_type | `blob_reuse_resurrect` | 2 | 2 | `BlobWrite` |
| cas_log.event_type | `exception` | 3 | 1 | removed |
| cas_log.event_type | `gc_lease_acquire` | 2 | 1 | removed |
| cas_log.event_type | `gc_lease_steal` | 2 | 1 | removed |
| cas_log.event_type | `gc_retire_decision` | 2 | 1 | removed |
| cas_log.event_type | `precommit` | 2 | 1 | `PrecommitAdd` |
| cas_log.event_type | `ref_drop` | 1 | 2 | `RefDrop` |
| cas_log.event_type | `root_remove` | 2 | 1 | `ManifestRelease` |
| cas_log.event_type | `watermark_renew` | 2 | 1 | `MountLeaseRenew` |
| cas_log.event_type | `indegree_zero` | 1 | 1 | `BlobCondemn` |
| cas_log.event_type | `mount_remount` | 1 | 1 | `MountRemount` |
| cas_log.event_type | `ref_publish` | 1 | 1 | removed |
| cas_log.event_type | `blob_retire` | 0 | 1 | `BlobCondemn` |
| cas_log.event_type | `blob_retire_replaced` | 0 | 1 | `BlobCondemn` |
| cas_log.event_type | `build_publish` | 0 | 1 | `RefPublish` |
| cas_log.event_type | `foreign_interference` | 0 | 1 | `ForeignInterference` |
| cas_log.event_type | `gc_fence_out` | 0 | 1 | `MountFence` |
| cas_log.event_type | `gc_fold_clamp` | 0 | 1 | NamespaceFoldHold, DeadPrecommitSkip |
| cas_log.event_type | `gc_rebuild` | 0 | 1 | `GCStateRebuild` |
| cas_log.event_type | `manifest_delete` | 0 | 1 | `ManifestDelete` |
| cas_log.event_type | `manifest_put` | 0 | 1 | `ManifestWrite` |
| cas_log.event_type | `mount_claim` | 0 | 1 | `MountClaim` |
| cas_log.event_type | `mount_conflict` | 0 | 1 | MountClaim, MountLeaseRenew |
| cas_log.status | `resurrect` | 0 | 4 | no row |
| cas_log.status | `corrupt` | 0 | 2 | status Failed |
| cas_log.status | `deferred` | 0 | 2 | no row |
| cas_log.status | `fenced` | 0 | 2 | status Ok |
| cas_log.status | `replaced` | 0 | 2 | status Ok |
| cas_log.status | `vanished` | 0 | 2 | status Conflict |
| cas_log.status | `pending` | 0 | 1 | status Ok |
| cas_log.status | `retired` | 0 | 1 | status Ok |
| cas_log.status | `spared` | 0 | 1 | status Ok |
| cas_log.detail_key | `superseded_token` | 0 | 1 | `old_object_version` |
| cas_log.column | `token` | 3 | 17 | object_version, build_id |
| cas_log.column | `detail` | 7 | 9 | removed |
| cas_log.column | `outcome` | 5 | 10 | status, reason |
| cas_log.column | `generation` | 3 | 11 | removed |
| cas_log.column | `object_hash` | 2 | 6 | blob_hash, manifest_id |
| cas_log.column | `object_kind` | 1 | 1 | removed |
| cas_log.column | `at_version` | 0 | 1 | `ref_log_id` |
| cas_gc_log.column | `outcome` | 5 | 10 | `status` |
| cas_gc_log.column | `objects_spared` | 8 | 5 | `blobs_spared` |
| cas_gc_log.column | `objects_deleted` | 6 | 5 | `blobs_deleted` |
| cas_gc_log.column | `objects_replaced` | 6 | 5 | `blobs_replaced` |
| cas_gc_log.column | `entries_condemned` | 4 | 5 | `blobs_condemned` |
| cas_gc_log.column | `objects_absent` | 4 | 4 | `blobs_already_absent` |
| cas_gc_log.column | `candidates_marked` | 4 | 3 | removed |
| cas_gc_log.column | `entries_graduated` | 4 | 3 | removed |
| cas_gc_log.column | `anomalies` | 2 | 4 | `namespaces_held` |
| cas_gc_log.column | `entries_redeleted` | 4 | 2 | removed |
| cas_gc_log.column | `fence_outs` | 3 | 3 | `mounts_fenced` |
| cas_gc_log.column | `entries_redelete_failed` | 2 | 1 | removed |
| cas_gc_log.column | `phase_duration_microseconds` | 2 | 1 | `duration_microseconds` |
| cas_gc_log.column | `event_type='Finish'` | 2 | 0 | `event_type='RoundFinish'` |
| cas_gc_log.column | `event_type='Phase'` | 1 | 0 | unchanged |
| cas_gc_log.phase | `fold_ref_group` | 5 | 1 | `GroupRefObjects` |
| cas_gc_log.phase | `handoff_reclaim` | 1 | 5 | `ReclaimUnusedGenerations` |
| cas_gc_log.phase | `fold_reduce` | 4 | 1 | `ReduceBlobReferences` |
| cas_gc_log.phase | `fold_ref_intake` | 4 | 1 | `ReadRefChanges` |
| cas_gc_log.phase | `manifest_deletes` | 1 | 3 | `DeleteReleasedManifests` |
| cas_gc_log.phase | `lease` | 2 | 1 | `AcquireLease` |
| cas_gc_log.phase | `pending_deletes` | 1 | 2 | `DeleteScheduledBlobs` |
| cas_gc_log.phase | `round_commit` | 1 | 2 | `CommitRound` |
| cas_gc_log.phase | `defer_decision` | 1 | 1 | `PlanFold` |
| cas_gc_log.phase | `fold_seal_read` | 1 | 1 | `LoadFoldState` |
| cas_gc_log.phase | `fold_seal_write` | 1 | 1 | `WriteFoldSeal` |
| cas_gc_log.phase | `heartbeat_floor` | 1 | 1 | `CheckMountLeases` |
| cas_gc_log.phase | `namespace_cleanup` | 1 | 1 | `DeleteRemovedNamespaceObjects` |
| cas_gc_log.phase | `orphan_sweep` | 1 | 1 | `DeleteOrphanManifests` |
| cas_gc_log.phase | `parent_seal_read` | 1 | 1 | `ReadParentSeal` |
| cas_gc_log.phase | `pre_fold_ref_drain` | 1 | 1 | `ReconcileNamespaceCatalog` |
| cas_gc_log.phase | `ref_object_cleanup` | 1 | 1 | `DeleteFoldedRefObjects` |
| cas_gc_log.phase_key | `round` | 0 | 3 | removed |
| cas_gc_log.phase_key | `deferred` | 0 | 2 | `is_fold_deferred` |
| cas_gc_log.phase_key | `objects_deleted` | 0 | 2 | `ref_objects_deleted` |
| cas_gc_log.phase_key | `replaced` | 0 | 2 | removed |
| cas_gc_log.phase_key | `suppress_destructive` | 0 | 2 | `is_deletion_suppressed` |
| cas_gc_log.phase_key | `terminated` | 0 | 2 | `mounts_terminated` |
| cas_gc_log.phase_key | `fold_seal_reads` | 0 | 1 | removed |
| cas_gc_log.phase_key | `janitor_deleted` | 1 | 0 | `objects_deleted` |
| cas_gc_log.phase_key | `janitor_keys` | 1 | 0 | `objects_listed` |
| cas_gc_log.phase_key | `janitor_pages` | 1 | 0 | removed |
| cas_gc_log.phase_key | `live` | 0 | 1 | `mounts_live` |
| cas_gc_log.phase_key | `spared` | 0 | 1 | removed |
| statement.column | `pending_candidates` | 2 | 3 | removed |
| statement.column | `acquired_lease` | 2 | 2 | `status` |
| statement.column | `pending_condemned` | 2 | 1 | `blobs_pending_delete` |
| statement.column | `pending_retired` | 2 | 1 | `blobs_with_confirmed_delete_intents` |
| statement.column | `clamped_shards` | 0 | 2 | `namespaces_clamped` |
| statement.column | `committed_refs_removed` | 1 | 1 | `refs_removed` |
| statement.column | `manifest_debris_removed` | 1 | 1 | `manifests_removed` |
| statement.column | `member_retired` | 1 | 1 | `status` |
| statement.column | `mountpoint_objects_removed` | 1 | 1 | `mount_objects_removed` |
| statement.column | `virgin_by_enumeration` | 0 | 2 | `is_baseline_absent` |
| statement.column | `adopted_seal_generation` | 0 | 1 | `parent_generation` |
| statement.column | `committed_refs` | 0 | 1 | `refs_committed` |
| statement.column | `live_precommits` | 0 | 1 | `precommits_live` |
| statement.column | `unowned_alive_manifests` | 0 | 1 | `manifests_unowned` |
| fsck.field | `physical_bytes` | 11 | 14 | `listed_stored_bytes` |
| fsck.field | `stale_edge` | 13 | 11 | `blobs_with_stale_references` |
| fsck.field | `distinct_blobs` | 12 | 9 | `blobs_reachable` |
| fsck.field | `referenced_logical_bytes` | 9 | 11 | `reachable_payload_bytes` |
| fsck.field | `pending_gc` | 12 | 6 | `blobs_unreachable_pending_delete` |
| fsck.field | `awaiting_gc` | 9 | 6 | `blobs_unreachable_awaiting_gc` |
| fsck.field | `total_blob_refs` | 7 | 8 | `blob_references_reachable` |
| fsck.field | `corrupted_runs` | 4 | 5 | `gc_metadata_objects_corrupted` |
| fsck.field | `lifeless_keys` | 5 | 3 | `objects_unattributed` |
| fsck.field | `chain_broken` | 4 | 3 | `namespaces_with_broken_ref_logs` |
| fsck.field | `dedup_ratio` | 7 | 0 | `deduplication_ratio` |
| fsck.field | `namespace_janitor_pending` | 1 | 2 | `namespace_objects_pending_cleanup` |
| fsck.field | `namespace_janitor_pending_bytes` | 1 | 2 | `namespace_objects_pending_cleanup_bytes` |
| fsck.field | `janitor_pending` | 2 | 0 | `namespace_objects_pending_cleanup` |
| fsck.field | `janitor_pending_lives` | 2 | 0 | `namespaces_pending_cleanup` |
| fsck.field | `namespace_janitor_pending_lives` | 1 | 1 | `namespaces_pending_cleanup` |
| fsck.field | `ref_records_walked` | 1 | 1 | `ref_log_records_checked` |

### G.3 Regression suite: names that are not in the inventory {#g-regression-unknown}

Names the suite uses that the reference tree `8a212b543b62` does not have. They come from other server builds, which the name module handles by asking the server which names exist.

| Name | Kind | Where | Note |
|---|---|---|---|
| `CASMetaPut`, `CASMetaCreateClean` | event | `cas/tests/steps/metrics.py`, `cas/tests/metrics.py` | the blob marker protocol, replaced by deletion intents |
| `CASMetaCompareSwap`, `CASMetaDelete`, `CASMetaResurrectClean`, `CASGCMetaOps`, `CASGCMetaWriteAnomaly` | event | `cas/tests/steps/metrics.py` | same |
| `CASMetaAdoptBackfill` | event | `cas/tests/steps/metrics.py`, `cas/requirements/requirements.py` | same |
| `CASMetaAbsentRepublish` | event | `cas/requirements/requirements.py`, `requirements.md` | same |
| `CASMetaHead` | event | `cas/soak/scenarios/BACKLOG.md` | same |
| `CASGCCondemnMarkerUnconfirmedCarry` | event | `cas/tests/steps/metrics.py`, `cas/soak/soak/signals.py` | today `CASGCIntentUnconfirmedCarry` (inference from the name) |
| `CASConditionalWriteFenceLostPostWrite` | event | `cas/tests/steps/metrics.py` | today `CASRequestFenceLostPostWrite` (inference from the name) |
| `CASBlobDeduplicationCacheHit`, `CASBlobHeadFirst` | event | soak cards `s01_s02`, `s09_s11`, `s12_s14`, `s19_s22`, one config, audit reports | a removed deduplication cache |
| `tree_delete`, `tree_strip`, `fail_closed` | `cas_log` type | `cas/soak/scripts/soak_watch.sh` | not among the 56 types |
| `ManifestAdopt` | `cas_log` type | `cas/soak/scripts/smoke_relink_validate.sh` | not among the 56 types |
| `dangling_access`, `corrupt_dangle`, `snap_journal_incoherent`, `exception`, `gc_retire_decision`, `gc_lease_acquire`, `gc_lease_steal`, `ref_publish` | `cas_log` type | `BAD_EVENT_TYPES` of both `observe.py`, `assertions.py`, cards `s12_s14`, `s13`, `s15_s18`, `s34_s35`, `s42`, `soak_watch.sh`, `requirements.py` | in the enum, never emitted: the checks that read them cannot fail |

Also found:

- `CAS_PROFILE_EVENTS` (`cas/tests/steps/metrics.py:11-195`) has 183 names: 173 of the 210 events of the reference tree and the 10 above. The test `cas_metric_registry_matches_binary` (`cas/tests/metrics.py:37-60`) asserts that the tuple equals the `CAS%` events of the server. It fails on every server whose event list differs, so it needs the name module first.
- `GC_RUN_COLUMNS` (`cas/tests/steps/gc.py:12-31`) has 18 of the 23 columns and reads the compatibility names `entries_graduated`, `entries_redeleted`.
- Identifiers that start with `CAS` and are not events (class and test names in reports, truncated words): `CASBackendContract`, `CASFsckAuthority`, `CASGCLeak`, `CASGCRebuild`, `CASInMemory`, `CASLocal`, `CASMountAwaitExpiry`, `CASStagingSweeper`, `CASGC`, `CASServer`, `CASRo`, `CASRootGe`.

### G.4 Regression suite: where access is centralised {#g-regression-helpers}

The suite has three parts with separate helpers. `cas/soak` is a copy of `utils/ca-soak` (same modules, plus `bridge.py`, `features.py`; without `gc-ab`).

| Part | File | Functions and constants | Surface |
|---|---|---|---|
| `cas/tests` | `cas/tests/steps/metrics.py` | `CAS_PROFILE_EVENTS`, `CAS_CURRENT_METRICS`, `INSERT_PROFILE_EVENTS`, `BLOB_PUT`; `cas_event`, `cas_event_grew`, `cas_event_unchanged`, `cas_gauge`, `cas_events_snapshot`, `cas_current_metrics`, `cas_metrics`, `cas_events_delta`, `blob_body_puts`, `blob_puts_avoided_or_deduped` | `system.events`, `system.metrics` |
| `cas/tests` | `cas/tests/steps/gc.py` | `GC_RUN_COLUMNS`, `parse_gc_run_report`, `run_garbage_collection`, `collect_garbage`, `stop_garbage_collection`, `start_garbage_collection` | `SYSTEM CAS GC RUN`, `STOP`, `START` |
| `cas/soak_tests` | `cas/soak_tests/steps/observe.py` | `CA_LOG`, `GC_LOG`, `BAD_EVENT_TYPES`, `_GC_COLS`; `ca_event_counts`, `ca_event_counts_all`, `event_total`, `gc_log_rows`, `gc_log_all`, `finish_durations`, `fsck_dangling`, `assert_fsck_clean`, `assert_fsck_count`, `classify_unreachable` | `system.cas_log`, `system.cas_gc_log`, `fsck` fields |
| `cas/soak_tests` | `cas/soak_tests/steps/cas_log.py` | `dump_cas_logs` | both logs |
| `cas/soak_tests` | `cas/soak_tests/steps/card.py` | the `LIKE 'CAS%'` events snapshot (`:40`) | `system.events` |
| `cas/soak_tests` | `cas/soak_tests/oracle/fsck.py` | `parse_fsck_summary`, `parse_fsck_detail`, `parse_fsck_stdout`, `stale_edge_verdict`, `parse_dryrun` | `cas-fsck`, `cas-gc-dryrun` output |
| `cas/soak_tests` | `cas/soak_tests/oracle/checker.py` | `PIPELINE_CLASSES`, `PIPELINE_SUMMARY_KEYS`, `deletion_pipeline_idle`, `dryrun_subset_check`, `require_clean_stale_edge` | `fsck` fields and class words |
| `cas/soak` | `cas/soak/soak/signals.py` | `CAS_SIGNAL_EVENT_NOTES`, `LATE_PUT_EVIDENCE_NOTES`, `LATE_PUT_VIOLATION_NOTES`, `GC_LOG`, `DETECTOR_METRICS`, `_DETECTOR_COLUMNS`; `signal_events_sql`, `read_signal_events`, `phase_summary_sql`, `parse_phase_summary` | `system.events`, `system.cas_gc_log` phases and keys |
| `cas/soak` | `cas/soak/soak/fsck.py`, `cas/soak/soak/metrics.py` | the `fsck` parser; `_COLS`, `_PHASE_COLS` | `cas-fsck`, `system.cas_gc_log` |
| `cas/soak` | `cas/soak/scenarios/framework/observe.py`, `assertions.py`, `gc.py` | `GC_LOG`, `CA_LOG`, `BAD_EVENT_TYPES`; the events snapshot (`:149`) | both logs, `system.events` |

Access is not fully centralised. 16 card files of `cas/soak/scenarios/cards` and 20 of `cas/soak_tests/cards` name events, event types and columns in their own SQL and dictionary lookups.

**The name module resolves by capability, not by version.** One file, `cas/names.py`, in the package that all three parts import (`cas/__init__.py` exists). Its data is the remap file, copied to `cas/names_remap.tsv` unchanged: no version column.

- The suite runs against several server builds, and two builds of one version can differ: a step of this work lands between them. A version number cannot tell them apart.
- Once per server the module reads which names exist: `SELECT event FROM system.events WHERE event LIKE 'CAS%' SETTINGS system_events_show_zero_values = 1` (the setting lists events that were never incremented, `src/Core/Settings.cpp:5612`) and `SELECT table, name, type FROM system.columns WHERE database = 'system' AND table IN ('cas_log', 'cas_gc_log', 'cas_gc', 'cas_mounts')`. Enum values come from the `type` text of `event_type`, `status` and `phase`.
- Tests name the new names. The module resolves each logical name to the one the server has: `event(name)`, `event_type(name)`, `column(table, name)`, `status(table, name)`, `phase(name)`, `phase_key(phase, key)`, `fsck_field(name)`, and the reverse for parsing output.
- Phase keys and `fsck` fields are not in `system.columns`. The module resolves them from the first row it reads: a `phase_metrics` map that has the old key, a `cas-fsck` line that starts with `{` or with `reachable=`.
- A fact that moved to another surface needs a reader function, not a name: `blob_head_misses(node)` reads `CASBlobHeadMiss` when the event exists, and `cas_requests_total{object="blob",request="head",outcome="miss"}` when `system.dimensional_metrics` has the family.
- No name changes its meaning: every request cell has a new name ending in `Requests`, so presence decides everything.

Callers, in the order that removes the most direct names:

1. `cas/tests/steps/metrics.py`: `CAS_PROFILE_EVENTS` becomes a function of the names the server has; `cas_event`, `cas_event_grew`, `cas_event_unchanged`, `cas_events_snapshot`, `cas_events_delta`, `blob_body_puts`, `blob_puts_avoided_or_deduped` resolve through the module. This one file covers 172 of the 302 names.
2. `cas/tests/steps/gc.py`: `GC_RUN_COLUMNS` and `parse_gc_run_report` return a row keyed by new names.
3. `cas/soak_tests/steps/observe.py` and `cas/soak/scenarios/framework/observe.py`: `ca_event_counts` maps `event_type` values on read; `gc_log_rows` maps `_GC_COLS`, the `event_type='Finish'` filter (`RoundFinish`) and `outcome` values.
4. `cas/soak_tests/oracle/fsck.py` and `cas/soak/soak/fsck.py`: the parsers accept the `key=value` line and the JSON line and return new field names.
5. `cas/soak/soak/signals.py`: the three event lists and `phase_summary_sql` resolve names; `_DETECTOR_COLUMNS` are phase keys.
6. The cards then read through these helpers. That part is the bulk of the 68 code files and is not mechanical.

Not established: whether every entry point of `cas/soak` has a server to ask before its first read.

## Rule problems {#rule-problems}

Only problems of the rules and claims of draft 5 that still hold after the second review. Resolved and gone from this list: the count of request cells, mixed delete batches, the four alert counters (R2.6), the map rule for `ProfileEvents` (R3.10), the meaning of "deleted" (R3.9), the exceptions of R3.5, millisecond durations (R3.6), the follower reads, the source of pending-delete bytes, missing bodies, idle reducer shards, the scope of the `CASFsck*` metrics, and a missing or damaged parent statistics object.

### Rules that gave a wrong or costly result {#rp-rules}

| # | Rule | What the literal rule does | Cost | Alternative |
|---|---|---|---|---|
| 1 | Statistics: byte sums only for a life folded from its first record | A life that predates the chain of statistics objects never gets a count or byte sums; a discontinuity makes every existing life unknown. The zero-ownership repair cannot reach them: it needs a known count. | The manifest metrics are absent on every pool that existed before the change, until every older table is dropped (D.5). `CASNamespacesWithoutStatistics` shows it. | The deferred baseline pass. |
| 2 | Statistics: writing the object is part of the fold | A failed write of an observability object fails a GC round attempt. | Deletions wait one attempt per failure. A store that accepts the seal and refuses this key would stop GC; no such case is known. | none; the spec chose it over a discontinuity per missed write |
| 3 | R3.10 | `namespaces_held` of `system.cas_gc_log` and of `SYSTEM CAS GC RUN` is `UInt64`, a state after the attempt. | An attempt that did not read the fold (`NotLeader`, a failure before `ReadRefChanges`) shows 0, which is not a measured zero. | `Nullable(UInt64)`, `NULL` when the attempt read no fold state |

### Claims of the spec that the code does not support {#rp-claims}

| # | Claim of draft 5 | What the code shows |
|---|---|---|
| 1 | Events table: `CASBlobsReusedBytes`, "blobs found present ...; payload bytes" | One of the two reuse sites records no size today (`CAS/Pool/CasPartWriteTxn.cpp:1049-1057`). The size must come from the manifest entry there. |
| 2 | `cas_log`, volume rule: "at most 1000 manifest rows per namespace" per round | Holds only if rows are written when a ref log record is accepted. Today the rows are emitted when the manifest body is read (`CAS/Gc/CasGc.cpp:1822`), before a hold can drop the record (`:3735-3736`). B.3 moves the emission to the merge and states the abort contract. |
| 3 | `cas_gc_log`: "`ProfileEvents`: the work of the round attempt or the phase, pool workers included" | Needs the wait of point 3 of "Attribution" in every phase that issues pool jobs. The fold's read-ahead is one object for five phases (`CasGc.cpp:2426`); jobs issued in `ReadRefChanges` can finish in `ReduceBlobReferences`. The wait at each phase end removes that overlap. A performance risk, not measured. |
| 4 | `cas_log`: "`RefResolve` rows are written for failures only" | Today no row is written on a failed resolve; both sites write on success (`CAS/Pool/CasRefLedger.cpp:434`, `CAS/Parts/PartFolderAccess.cpp:242`). The failure row is new code at both sites, with a test. |
| 5 | Glossary: `round` is the round an attempt works toward | Today a deferred attempt reports the last committed round (`CAS/Gc/CasGc.cpp:1060`) and a failed one reports 0 or the committed round (`CAS/Gc/CasGcScheduler.cpp:280-283`). The target round is a change of `RoundReport::round`. |

### Reviewer findings not applied {#rp-not-applied}

Every finding of both rounds that concerns an appendix or the remap file is applied, except:

| Finding | Not applied because |
|---|---|
| Round 1, Names, D.2: `round_elapsed_ms`, `phase_elapsed_ms` should be `elapsed`, `phase_elapsed` in seconds, as `system.merges` | The spec fixes `round_elapsed_microseconds`, `phase_elapsed_microseconds` (R3.6, the `system.cas_gc` table). |
| Round 1, Simplifications: keep the useful sparse columns | Applied for `new_ref_name`, `object_key`, `target_server_root_id`. Not for `server_uuid` and `renewal_sequence`: the spec's column list does not have them. Their facts are in "still lost" of B.5. |
| Round 1, Names, C.3: `FinalizeNamespaceRemovals`, `GroupReferenceObjects`, `ReadReferenceChanges` | Other names of the same pattern: `ReconcileNamespaceCatalog` (the phase also cancels creations), `GroupRefObjects`, `ReadRefChanges` (the glossary keeps "reference" for a blob used by a manifest; these phases read refs). |
| Round 1, Names, A30-36: `CASRelinkConfirmationsUnknown` | Applied, and the event is kept next to the family. By R1 the two are near duplicates (same entity, same scope); the event stays for alerts read from `system.events`. |
| Round 1, Design 17, first bullet: do not stack on PR 3000 | Not accepted by the spec's review record. |
| Round 1, Simplifications: dropping `transport` needs explicit acceptance | Still dropped; listed in B.5. The acceptance is the owner's. |
| Round 2, section 6: prove the statistics size limit against `checkFoldSealReservation` | Not proven. D.4 states the limit on its own and says the relation is not established. |
| Round 2, section 5: "How much physical space did GC actually reclaim?", "Which namespace currently blocks ref-log writes?" | No surface answers them. The deletion counters disclaim reclaimed space; the blocked namespaces are CAS-68, out of scope. |

### What these appendices do not establish {#rp-limits}

- Reader counts are by name match (rules in Appendix G.1). A test that reads an event through a variable or a dump of every `CAS%` event is not counted.
- "The tests read instead" is a proposal per row. No test was rewritten or run. The four stateless tests, five integration tests and four gtest files of Appendix A were read; the other readers were not.
- The producers of the 33 cells are one site each, found by `git grep` for the backend calls. Callers that reach the backend through a function pointer or a wrapper not named `op` were not searched.
- Whether every merged old name counts today was not checked.
- The failing paths of `RefResolve`, the conditions of `disk_not_ready` and the refusal causes of a rebuild were not read. That nothing deletes a key under `gc/server-roots/` rests on one `git grep`.
- `computeHeartbeatFloor` and `CatalogLifecycleReconciler::reconcile` were not read; their rows in D.1 and D.6 rest on the call sites.
- No size, rate, latency or memory figure was measured. The sizes in D.4 are computed from the example encoding. The rate of dead unfinished parts, which decides how often a life's byte sums are hidden, was not measured.
- The fixed `reason` sentences are not written.
- The `cas-inspect` renames of E.3 cover the render functions of `CasInspect.cpp`; the claim code was not read for the meanings of the `MountClaim` codes of B.8.
- The 43 events that move to `phase_metrics` or `cas_log` were not re-checked one by one against R2.6; the four alert counters were.
- `altinity/antalya-26.6` was read at the local remote-tracking ref `7f385829bd3a`, not fetched.
