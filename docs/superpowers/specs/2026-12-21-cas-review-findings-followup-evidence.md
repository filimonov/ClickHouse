# CAS review findings follow-up: evidence {#cas-review-findings-followup-evidence}

Census tables, inventories and dispositions behind `2026-12-21-cas-review-findings-followup-design.md` (the main spec)
and `2026-12-21-cas-rebuild-condemned-rows-design.md` (the A2 spec). Decisions are in the specs; this file holds what
they rest on.

File and line references are at `87a4515908ab`; a bare `:N` continues the file named before it.
`CA/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.

## A1: cause census {#a1-cause-census}

One row per exit of the rebuild's recovery and window code. Columns:
- **Today / New:** what the rebuild does with the cause.
- **Stable:** does the same evidence give the same result on a second read. `yes`: the same bytes decode the same
  way. `store`: an absence, stable only on a store that keeps every acknowledged object and answers 404 only for a
  missing one (CAS-634). `no`: a transient condition.
- **Avoidable:** can a later checkpoint, owner set, seal or round make the next rebuild skip this evidence.

The two last columns are independent. Example: a damaged record at a cursor above the checkpoint snapshot is stable.
Once a later snapshot passes that cursor in the same epoch, the next rebuild does not read the record
(`CA/Pool/CasRefProtocol.cpp:1093-1106`, `:1114-1115`).

A stored query exception (`CA/Backend/CasOwner.cpp:110-125`) can leave any read with any code. It is preserved by
identity and is not a row of these tables.

### Table 1. Recovery, before the window walk {#a1-table-1}

Recovery runs before `ownerChangesAbove` and reads the same keys first (`CA/Gc/CasGc.cpp:7378-7413`). No exit of this
table changes.

| Cause | Evidence | Today and new | Stable | Avoidable |
|---|---|---|---|---|
| Catalog row absent, `Creating`, or in an unsupported lifecycle | `chooseRecoveryGrounding` throws `INVALID_STATE`, `CA/Pool/CasRefCkpt.cpp:23-26`. The catalog cut excludes these lives | round fails | — | — |
| Checkpoint absent, or without `life_epoch` | `:27-28`; called at `CasGc.cpp:7382-7383` | round fails | — | — |
| Checkpoint invariants; old-generation frontier checks; base without a successor | `CasRefCkpt.cpp:30`, `:32-42`, `:47-49`, `CORRUPTED_DATA` | round fails | yes | yes |
| Checkpoint does not decode, or is in a newer format | the decode `catch` stores the message (`CasGc.cpp:2720-2738`); `:7361-7364` raises `CORRUPTED_DATA` for both, so the original code is lost | round fails | yes | yes |
| Snapshot base: witness log, predecessor seal or snapshot missing, badly linked, undecodable or in a newer format | `readCheckpointSnapshotBase`, `CasRefProtocol.cpp:1136`; `catch` at `:1257-1262` | round fails, or recovery restarts when the checkpoint moved | by cause | yes |
| Stop planning and bounded replay | `planRefStops`, `CasGc.cpp:7386-7388`; recovery `:7394-7395`. The walk `catch` (`CasRefProtocol.cpp:1295-1299`) re-reads the checkpoint only when `replay_failed` is set, and that is set only around `applyOne` (`:1272-1280`) | round fails or recovery restarts | by cause | yes |
| Checkpoint moved | restart limit, `CasGc.cpp:7405-7408`; checkpoint gone on re-read, `:7409-7412`. Movement is checked at these guarded failures, not for every error | `throwCasRequestRetryLater` | no | — |
| Store error, stop, memory limit | propagate | round fails | no | — |
| "The life has no checkpoint" (`CasGc.cpp:7433`); "the checkpoint names no life epoch" (`:6745-6749`) | unreachable: `chooseRecoveryGrounding` throws first | chain end, never taken | — | — |

### Table 2. Cursor resolution {#a1-table-2}

`resolveRefCursorSuccessor`, `CasRefProtocol.cpp:1038-1134`, called from `ownerChangesAbove` (`CasGc.cpp:6760-6778`).
A bare `:N` in this table is in `CasRefProtocol.cpp`.

| Cause | Evidence | Today | New | Stable | Avoidable |
|---|---|---|---|---|---|
| Cursor is zero | the resolver is not called; the walk starts at `{life_epoch, 1}` (`CasGc.cpp:6751-6760`) | walk | walk | — | — |
| Cursor below a snapshot of the same epoch | `:1114-1115`: ordinary successor, the cursor record is not read | walk | walk | — | — |
| Valid record at the cursor | `:1093-1105`: ordinary successor or an epoch transition | walk | walk | — | — |
| Backlink of a head equals the cursor; later backlink in the cursor epoch; earlier epoch head | `:1124-1125`, `:1130-1131`, `:1132` | walk | walk | — | — |
| `Terminal`, replay ended at the cursor | `CasGc.cpp:6769-6772` | no changes | no changes | — | — |
| `Terminal`, replay ended elsewhere | `CasGc.cpp:6773-6774`. Two observations disagree; nothing shows which is wrong | chain end | chain end | no proof | yes |
| Record at the cursor absent (cursor at or above the snapshot) | `:1097-1098` | chain end | chain end | store | yes |
| Record at the cursor: bad bytes | `read_record`, `:1059-1083` | chain end | chain end | yes | yes |
| Record at the cursor: newer format | `read_record` stores the message for `UNKNOWN_FORMAT_VERSION` too (`:1075`) | chain end | **round fails**, error names the key | yes, until an upgrade | yes |
| Epoch head absent | `:1119-1120` | chain end | chain end | store | yes |
| Epoch head: bad bytes | `:1119-1120` | chain end | chain end | yes | yes |
| Epoch head: newer format | `:1119-1120` | chain end | **round fails**, error names the key | yes, until an upgrade | yes |
| Epoch head without a backlink; backlink below the cursor | `:1121-1122`, `:1126-1129` | chain end | chain end | yes | yes |
| Cursor without a representable successor | `ordinary_successor`, `:1084-1090`, `CORRUPTED_DATA`; reached from `:1115` and `:1131` | chain end | chain end | yes | no |
| Record decodes, successor or epoch transition invalid | `refChainSuccessor`, `refEpochTransitionOf`, `:84-106` | chain end | chain end | yes | yes |
| Store answer without a valid incarnation, on any read | main spec, A1 step 1 | chain end | **round fails** | by source | yes |
| Other store error, stop, memory limit | propagate | round fails | round fails | no | — |

A store answer without a valid incarnation has three known sources. `CasRequests::mint`
(`CA/Backend/CasRequests.cpp:413-418`) refuses whatever the backend returned. The GCS dialect check
(`src/IO/S3/GCSConditionalDialect.cpp:246`) and `emuMintToken` (`CA/Backend/CasObjectStorageBackend.cpp:541`) describe
the stored object, so the same answer returns until the object is rewritten.

### Table 3. Window walk {#a1-table-3}

`walkRefChain`, `CasRefProtocol.cpp:906-1036`; visitor and end check in `ownerChangesAbove`, `CasGc.cpp:6779-6811`.
The walk has five explicit `fail` exits; all are rows. The visitor always returns `true` (`CasGc.cpp:6803`) and the
origin carries no checkpoint token (`:6750-6757`), so the walk cannot end as `Stopped` or `BaseMoved`.
A bare `:N` in this table is in `CasRefProtocol.cpp`.

| Cause | Evidence | Today | New | Stable | Avoidable |
|---|---|---|---|---|---|
| Record after the cursor: bad bytes (`CORRUPTED_DATA`, `CANNOT_PARSE_ESCAPE_SEQUENCE`, `TOO_DEEP_RECURSION`) | decode `try`, `:991-1006`; it also covers link validation and the successor | chain end | chain end | yes | no |
| Record after the cursor: newer format | rethrown at `CasGc.cpp:6816-6817` | round fails | round fails | yes, until an upgrade | no |
| Record decodes, chain link invalid | `validateRefChainLink`, `:108-127`, inside the decode `try` | chain end | chain end | yes | no |
| Record decodes, owner transition has no known shape | `classifyOwnerTransitionShape` throws, `CA/Formats/CasRefLogFormat.cpp:579-589`, called from `manifestEdgesOfTxn` (`CasRefProtocol.cpp:794`) | chain end | chain end | yes | no |
| Unhandled shape enumerator | `CasRefProtocol.cpp:815`, a guard for a future value | chain end, never taken | same | — | — |
| Chain passes the replay end | `:965-967`. A conflicting successor can cause it too | chain end | chain end | no proof | yes |
| Log absent at or below the checkpoint frontier | `:979-981`. At the fixed end the walk does not read (`:968-972`), so this can be a planned absence | chain end | chain end | store | yes |
| Log absent below the replay end | `:982-984` | chain end | chain end | store | yes |
| Terminal record below the frontier; frontier not on the chain | `:1010-1012`, `:1013-1015` | chain end | chain end | yes, for this frontier | yes |
| Walk end differs from the replay end | `CasGc.cpp:6805-6810` compares end kind and key. Two observations disagree | chain end | chain end | no proof | yes |
| Owner count outside 0..1 after the replay | `CasGc.cpp:7449-7450`, a guard with no known input | chain end | chain end | yes | no |
| Store answer without a valid incarnation | main spec, A1 step 1 | chain end | **round fails** | by source | yes |
| Other store error, stop, memory limit | propagate | round fails | round fails | no | — |

`TOO_DEEP_RECURSION` has one reachable source here: JSON depth above 1000. CAS decodes with the default JSON settings
(`CA/Formats/CasTextFormat.cpp:35-39`), `max_depth` is 1000 (`src/Formats/FormatSettings.h:309`), and the depth check
runs before the stack check, which first fires at depth 1024 (`src/IO/ReadHelpers.cpp:1894-1902`).

### Table 4. State of the prior seal {#a1-table-4}

`CasGc.cpp:7076-7153`, `:7414-7460`, `:7575-7589`. No row changes in A1.

| State | Behaviour |
|---|---|
| Adopted seal, life not held | rebuilt at its cursor when the window succeeds (`:7431-7455`). A life the seal does not know starts at zero |
| Adopted seal held the life | rebuilt at the recovered chain end (`:7456-7460`). The hold is kept only when its position is above that end; else it is cleared (`:7575-7589`) |
| Seal found by listing | used when `gc/state` is lost or undecodable, and for a readable state at generation 0 (`:7119-7135`). Chain end for a life whose cursor is below the end; holds pass the same position test |
| No seal found by enumeration | every life rebuilt at its chain end; reported as a baseline inferred as new (`virgin_by_enumeration`, `:7128`) |
| Readable state at a nonzero generation names a missing or undecodable seal | the rebuild is refused (`:7076-7092`) |

### Table 5. Manifest roles {#a1-table-5}

`CasGc.cpp:7471-7563`; the plan of reads is `planOwnerReads` (`:6847-6898`), which keeps role, `counted` and
`kind_at_cut` apart (`OwnerRead`, `:6825-6841`).

| Role and outcome | Evidence | Today | New | Stable | Avoidable |
|---|---|---|---|---|---|
| Committed owner at the recovered end (also one added after the cursor), body absent | `:7518-7524` | refusal, no commit | same | store | yes: a later removal |
| Precommit counted at the cut, body absent | `:7527-7538`; the refusal text says to retry after abandonment or stale-precommit cleanup | refusal, no commit | same (CAS-648) | store | yes |
| Precommit added after the cursor, unfinished | `:6882-6883` | not read | same | — | — |
| Removed after the cursor, committed owner, body absent | `:7541-7543` | chain end | chain end | store | yes |
| Removed after the cursor, precommit only, body absent | `:7544` | skipped, cursor kept | same | store | — |
| Removed after the cursor: bad bytes, or the body names another ref or namespace | `:7499-7509`; `decodeFoldedManifest`, `:2554-2565` | chain end | chain end | yes | no |
| Removed after the cursor: newer format | `:7503` | round fails | round fails | yes, until an upgrade | no |
| Removed after the cursor: unknown hash algorithm | `blobHashAlgoFromWord` throws `CORRUPTED_DATA` today | chain end | **round fails** (step 3) | yes, until an upgrade | no |
| Current owner or checked-only owner: bad bytes or newer format | `:7499-7509` rethrows | round fails | round fails | yes | yes |
| Readable counted manifest | `:7512-7513` | edges and sums | same | — | — |
| Readable checked-only manifest (a promoted owner above the kept cursor) | `:7512-7513`, `:7546-7547` | neither edges nor sums; the next fold installs the edge | same | — | — |
| Hash algorithm not admitted by the pool | `foldDecodedManifest`, outside the decode `try` (`:7510-7513`) | round fails | round fails | — | — |
| Store error on the read | `takeRead`, `:7491`, outside the `try` | round fails | round fails | no | — |

The second pass discards the partial deltas and counts of the first (`:7556-7562`).
`CASGCRebuild.RemovedPrecommitThatNeverActivatedKeepsItsTableAtTheCursor` pins the "skipped" row.

## Read completeness {#read-completeness}

A1 separates failures that the read boundary signals. It cannot classify an exception the backend never raised.
- A body that ends early without an error reaches the decoder as a truncated record, `CORRUPTED_DATA`
  (`CasTextFormat.cpp:381-382`).
- Fixed-length and chunked HTTP bodies detect an early end (`base/poco/Net/src/HTTPFixedLengthStream.cpp`,
  `HTTPChunkedStream.cpp`). A close-delimited body does not, and `src/IO/ReadBufferFromIStream.cpp` takes a
  non-positive read for the end of the data.
- So a clean short response can reach a decoder and be read as bad bytes. The main spec lists this under non-goals.
  The A2 spec reads an adopted run twice for the same reason.

Not established here: whether any supported store sends a close-delimited object body.

## Best-effort sites {#best-effort}

These absorb exceptions by design and stay as they are. They are not reconstruction evidence.
- Statistics steps: `Gc::tryStatisticsStep`, `CasGc.cpp:6233`.
- Discarded read-ahead reads: `CA/Gc/CasGcReadAhead.cpp:188-204`.

## A1: inventories {#a1-inventories}

### The error number {#a1-error-number}

`src/Common/ErrorCodes.cpp` holds the CAS codes 1037-1039 (`:696-698`) and `constexpr ErrorCode END = 1039` (`:715`).
1040 needs the code line and the new `END`: two lines. A free number below 1037 needs one line; 1022-1036 are unused
in this tree but may be taken upstream. The main spec takes 1040.

### Status of the reused resolver {#a1-callee-status}

| `resolveRefCursorSuccessor` returns | Fold | Orphan manifest sweep | Rebuild today | Rebuild new |
|---|---|---|---|---|
| `Key` | continue | continue | walk | walk |
| `Terminal` | frontier proven | done if the checkpoint did not move | replay check | replay check |
| `Hold` with `newer_format_key` | namespace waits | nothing deleted | chain end | round fails |
| `Hold` without it | namespace waits | nothing deleted | chain end | chain end |

### Users of the error classification {#a1-classification-users}

The new code answers each classifier as `CORRUPTED_DATA` from a read verb does today.

| User | Answer | Note |
|---|---|---|
| `classifyReadFault`, `CasRequests.cpp:660-673` | `Propagate`, one attempt | The three other malformed-record codes are not deterministic local failures (`:257-261`, `:322-326`): the read loop retries them as store answers. Unchanged: the conversion is around the loop |
| `readLoop` observer, `CA/Backend/CasRequests.h:696-718` | not a store answer | |
| Read-back of write settlement, `observe`, `CasRequests.cpp:1250-1288`; callers `:1437`, `:1793` | local fault, rethrown (`:1270`) | It calls `headUnder` or `readUnder`, so it sees the new code where it saw `CORRUPTED_DATA` |
| Write attempts | not converted | A write response without a valid incarnation is `Ambiguous` (`tryMint`, `:1612-1615`). `emuObserveToken` under a conditional write or delete (`CasObjectStorageBackend.cpp:843`, `:943`) keeps `CORRUPTED_DATA` |
| `isTransientGcRoundError`, `CA/Gc/CasGcScheduler.cpp:52-66` | not transient | A scheduled round that fails with it clears the leadership hint (`:912-913`); a manual round does not (`:708-717`) |
| `Exception::isErrorCodeImportant`, `src/Common/Exception.cpp:312-326` | **changes**: not in the list | The new exception forces no ERROR line when it dies unlogged. The original `CORRUPTED_DATA` exception can still force one when it is destroyed at the conversion. No promise either way |

Publish-side sites that keep `CORRUPTED_DATA`: `CA/Backend/CasBackend.h:164`, `:193` (payload digest and size) and
`CasObjectStorageBackend.cpp:869` (payload source without a reader). They describe local payload data.

### Sites that compare with `CORRUPTED_DATA` {#a1-comparison-sites}

Source: `git grep -n -E "(==|!=) *ErrorCodes::CORRUPTED_DATA"` under `CA/`: 25 lines with
`CA/Tools/CasInspect.cpp:653`. Of these, 8 are in the first table, 15 in the decode-only list, and 2 are the
predicates (`CasRequests.cpp:260`, `CasRequests.h:71`). The plan repeats the grep.

Sites with a store read inside the `try`. A store answer stops being read as corruption there:

| Site | Store answer without an incarnation, today | After |
|---|---|---|
| `ownerChangesAbove`, `CasGc.cpp:6813-6820` | chain end, commit | round fails |
| `AdoptedRunReader::reportingRefusal`, `CA/Gc/CasBlobInDegree.cpp:198-218`: fsck (`CA/Tools/CasFsck.cpp:854-856`), `previewDeletes` | run reported corrupt | exception propagates |
| `nextInRunChecked`, `CasBlobInDegree.cpp:230-253` | `view->next` can refill from the store (comment at `:241`); the `catch` adds a message (`:242-243`) | the added message is skipped |
| Pool migration, `CA/Tools/CasMigratePool.cpp:492-507` | a `Throw` reader: the exception propagates, with context added at `:502` | propagates without that context |
| fsck ref stream, `CasFsck.cpp:556-563` | `namespaces_chain_broken` | recorded as not checked |
| Snapshot base: `failureJudgedAgainstCkpt` (`CasRefProtocol.cpp:135-138`), used at `:1257-1262` and `CA/Pool/CasRefLedger.cpp:1238-1249` | checkpoint re-read; recovery may restart as `BaseMoved` | propagates without the re-read |
| Ledger recovery, `CasRefLedger.cpp:1914` | corruption confirmed against the catalog | fails as a non-transient error |
| Fold merge, `CasGc.cpp:5530-5537` | `throwIfStateMoved` first, which can replace the error by the state-moved one | the exception |
| `readCkpt` of `cas-inspect`, `CasInspect.cpp:653` | reported as undecodable | exception propagates |

Not changed by a store answer: the walk `catch` at `CasRefProtocol.cpp:1295-1299` and the callers of
`restartsOnMovedBase` at `:1000`, `CasRefLedger.cpp:1299`, `:1440` act on `replay_failed` or a decode, not on a read.

Decode only, no store read inside the `try`: `CA/ContentAddressedMetadataStorage.cpp:2597`, `CasTextFormat.cpp:156`,
`CasBlobInDegree.cpp:266`, `CasGc.cpp:6562`, `CA/Gc/CasGcMaintenanceState.cpp:24`, `CA/Pool/CasManifestReader.cpp:109`,
`CA/Pool/CasPool.cpp:2245`, `CasRefLedger.cpp:199`, `CasFsck.cpp:840`, `:1113`, `:1155`, `:1216`, `:1244`, `:1731`,
`CasMigratePool.cpp:114`.

Callers of `isMalformedStoredRecordError` (`CasRequests.h:69-77`), untruncated: `CasGc.cpp:3062`, `:4046`, `:4404`,
`:6816`, `:7023`, `:7044`, `:7503`, `CasGcScheduler.cpp:269`, `CA/Gc/CasOrphanManifestSweep.cpp:974`,
`CasRefProtocol.cpp:1075`. None needs an edit: a store answer no longer matches the predicate.

### Decoders of a blob hash algorithm {#a1-hash-algorithm-decoders}

| Caller | Unknown algorithm today | After |
|---|---|---|
| Rebuild, part removed after the cursor, `CasGc.cpp:7499-7509` | chain end | round fails |
| Rebuild, other roles | round fails, `CORRUPTED_DATA` | round fails, `UNKNOWN_FORMAT_VERSION` |
| Regular fold, `foldManifestEdges` at `CasGc.cpp:4487`, outside the intake `catch` | exception leaves the fold | same, other code |
| Orphan manifest sweep, `CasOrphanManifestSweep.cpp:968-985` | manifest retained, counted undecodable | same: the predicate takes both codes |
| fsck stale-edge check, `CasFsck.cpp:1723-1731` | handles both codes | same |
| fsck manifest of a namespace, `CasFsck.cpp:1385` | the per-namespace `catch` (`:1415-1422`) records the namespace as not checked, for any code | same |
| `cas-inspect`, `CasInspect.cpp:570` | exception | same, other code |
| Part read, `CasManifestReader.cpp:101-112` | `ManifestInvalid` event, `CORRUPTED_DATA` | the event for both codes, `UNKNOWN_FORMAT_VERSION`. The widened `catch` also takes a newer header and an unknown critical key |
| Relink of a fetched part, `ContentAddressedMetadataStorage.cpp:2590-2602` | byte fetch (`MechanismFallbackAllowed`) | main spec, open decision 2 |
| Own-encoding checks of a writer, `CA/Pool/CasPartWriteTxn.cpp:789`, `CA/Parts/PartFolderAccess.cpp:761-767` | cannot meet one: the writer encodes an admitted algorithm | same |
| GC outcome log, `CasGc.cpp:2157-2164` | a decode error becomes `ABORTED` | same |
| Pool meta `algos_used`, refresh in `CasPool.cpp:156-161` | `catch (...)` returns `StayTransient` | same |
| Pool meta `algos_used`, open, admission and migration | mount or command fails | same, other code |
| Blob and intent keys, `algoFromPathSegment`, `CA/Formats/CasLayout.cpp:43` | returns no value: the key reads as "not a blob key", an intent key as malformed | same. Not changed by step 3 |
| Run record key, `algoFromByte`, `Throw` readers: regular fold of parent runs, pool migration | exception | same, other code |
| Run record key, `Report` readers: fsck, `previewDeletes` | run reported corrupt | exception propagates |
| Run record key, `cas-inspect`, `CasInspect.cpp:463-465`, `:622-623` | exception | same, other code |
| Run record key, row reader of the A2 spec | — | round fails |

## A1: tests that pin the old codes {#a1-test-pins}

Paths are under `src/Disks/tests/`.

| Test | Pins today | Change |
|---|---|---|
| `CASBackendPrimitives.ReadRefusesAValueThatIsNotAnIncarnation`, `gtest_cas_requests.cpp:739` | `CORRUPTED_DATA` from `op.read` | the new code |
| `CASBackendGenerationS3.HeadMissingGenerationThrows`, `HeadNonNumericGenerationThrows`, `gtest_cas_backend_generation.cpp:925`, `:938` | `CORRUPTED_DATA` from `op.head` | the new code |
| `CASRequests.ADeterministicLocalFailureSurfacesUnchangedWithoutAReissue`, `gtest_cas_requests.cpp:2698-2711` | a backend-thrown `CORRUPTED_DATA` leaves `read` unchanged, one attempt | the new code, one attempt; a twin with `BAD_ARGUMENTS` keeps "unchanged" |
| `gtest_cas_part_folder_access.cpp:2073-2081`, `:2365-2366`, `:2430` | leader and follower see the backend's `CORRUPTED_DATA` | the new code |
| `gtest_cas_gc_pool_statistics.cpp:4104-4119`, `:4155-4168`, `:4256-4277` | a `CORRUPTED_DATA` thrown inside `Backend::read` (`cas_sweep_test_support.h:32-46`) on the manifest, pool meta and prior seal read fails the rebuild with that code | the new code; message, `didFire`, the chain-end log count and the adopted state unchanged |
| `gtest_cas_directory_probes.cpp:162-166`, `:458-472` | an object-storage read of a manifest that throws `CORRUPTED_DATA` reaches `existsDirectory` with that code | the new code; message and the single GET unchanged |
| `gtest_cas_owner_stop.cpp:3006-3008` | the failed resolution read reports the original code | the new code |
| `gtest_cas_owner_stop.cpp:3413-3452` | read, observation and raw probe hand on the original `exception_ptr` for `CORRUPTED_DATA` | identity kept for a stored query exception; the plain-fault variant uses `BAD_ARGUMENTS`; the raw probe is not converted |
| `CASRefWriterRecoveryRetry.StoredCorruptedDataStartsNoCheckpointReread`, `gtest_cas_ref_writer.cpp:9416-9418` | text and read count, which a replacement exception would satisfy | adds the identity and code assertions |
| `blobHashAlgoFromWord("nope")`, `gtest_cas_wire_vocab.cpp:82` | `CORRUPTED_DATA` | `UNKNOWN_FORMAT_VERSION` |
| `CASPartManifestFormat.UnknownEntryAlgoFailsClosed`, `gtest_cas_part_manifest_format.cpp:682` | `CORRUPTED_DATA` | `UNKNOWN_FORMAT_VERSION` |
| `gtest_cas_format_battery.cpp:47-58` | the `["unknown"]` algorithm array shares a `CORRUPTED_DATA` assertion with malformed arrays | split out, `UNKNOWN_FORMAT_VERSION` |
| Predicate table, `gtest_cas_decode_errors.cpp:126-132` | the four codes | not changed; gains a negative entry for the new code |

## A3: why the early signal is safe {#a3-proof}

From `CA/Gc/CasGcScheduler.cpp` and `CA/ContentAddressedMetadataStorage.cpp`:
- The stop signal is the state itself: `stopRequested` is `scheduler_state == Stopped` (`CasGcScheduler.cpp:232-236`).
- `requestStop` is a no-op on a stopped scheduler (`:192-205`).
- `start` joins the workers that a `requestStop` left, then sets `Running` (`:147-158`). A signalled round cannot run
  on through a restart.
- `gcStop` has no throwing check between its locks (`ContentAddressedMetadataStorage.cpp:1142-1187`), so an early
  signal is always followed by its own `stop`.
- The snapshot is a `shared_ptr` taken under `pointer_mutex`: a `shutdown` or a FORGET (`:1116`) between the snapshot
  and the signal finds the object alive.
- FORGET: `forgetDisk` holds `lifecycle_mutex` and `gc_scheduler_mutex` (`:1100-1101`), so no START runs after the
  early signal. `Pool::forgetDisk` returns early for a pool that is already terminal (`CA/Pool/CasPool.cpp:1412-1413`)
  and otherwise calls the GC callback after intent and fence (`:1424`, `:1429`, `:1435-1436`).

## Series B: panels and sites left as they are {#b-unchanged-panels}

| Panel | Why it stays |
|---|---|
| SQL GC, panels 26 and 27 | peak panels: the highest figure any server reported in a minute. Their descriptions say so |
| SQL overview, panel 5 | `has_stats` is a condition of `argMaxIf`, not a filter on disks; `stats_complete = countIf(has_stats) = arrayUniq([$disk])` makes the result `NULL` when a selected disk has no statistics |
| SQL overview, panel 47 | reuses panel 5 (`"panelId": 5`) and maps `NULL` to `unknown` |
| SQL GC, panel 44 | one aggregate over the selected disks, `extrapolate` already `false`. Changes only its description, with option (a) of open decision 4 |
| Prometheus panels that select by generation, and the statistics age panel | for a disk without statistics they show no data; panel 44 of the overview says why |
| Rule `CasPoolStatisticsMissing`, native and operator | main spec, B3 |
| Operator rule file | groups by `namespace` and `chi`: one copy judges each pool (`utils/cas-monitoring/README.md:97`) |

Facts behind B3:
- The statistics series exist only for a mounted pool with a GC scheduler (`statisticsMetrics`,
  `ContentAddressedMetadataStorage.cpp:449-478`; `poolStatisticsView`, `:435-447`).
- `holdsMountedPoolIdentity` (`:421-433`) is false only for `IdentityLost`, `VanishedReplaced` and `VanishedForgotten`.
- The generation series exists whenever the server shows a statistics head, also with unknown sums
  (`CA/CasDiskMetrics.cpp:140-152`). `CASDiskIsLive` is exported as 1 or 0 (`:176`).
- `CASGCIsLeader` is exported only when `gcHealth` returns a value
  (`src/Interpreters/ServerAsynchronousMetrics.cpp:421-423`).

## B2: the pool-wide native rules {#b2-pool-wide-rules}

Rules of `utils/cas-monitoring/alerts/cas-alerts-prometheus.yml` that aggregate with no pool label, with the line of
each `alert:`.

| Rule | Line | Rule | Line |
|---|---|---|---|
| `CasNoGcLeader` | 136 | `CasFsckIncomplete` | 277 |
| `CasGcSchedulerMissing` | 145 | `CasPoolBlobSumsUnknown` | 301 |
| `CasGcNoFirstSuccess` | 154 | `CasPoolManifestSumsUnknown` | 311 |
| `CasGcStoppedEverywhere` | 172 | `CasPoolStatisticsMissing` | 321 |
| `CasGcSuccessStale` | 181 | `CasNamespaceBacklogGrowing` | 334 |
| `CasGcRoundSlow` | 199 | `CasNamespaceRemovalStuck` | 344 |
| `CasPoolMemberMissing` | 229 | `CasGarbageShareHigh` | 356 |
| `CasMountsFencedByGC` | 238 | `CasOldestGarbageAgeHigh` | 367 |
| `CasFsckProblem` | 268 | | |

`CasServerDown` (line 220) carries `job="clickhouse"`. `alerts/tests/cas-alerts-scoped.rules.yml:1-17` holds the two
variants of `CasGcNoFirstSuccess`: native with `job="cas-pool-a"`, operator with `chi="pool-a"`.

## Checklist: items without a user-facing defect {#checklist}

Done in passing if the touched file is open. No design.

- `planOwnerReads` call in the rebuild (`CasGc.cpp:7474`): pass `std::move(owners_at_cursor)`. No functional test.
- `test_gc_rebuild_round_on_two_servers` (`tests/integration/test_cas_cross_table_copy_gc/test.py:690`) depends on
  `PART_LOG_MARGIN_MS = 20` (`:607`). Its nodes use RustFS directly (`:82-97`), with no S3 proxy, so a deterministic
  overlap needs a pausable failpoint in the `ReplayOwners` phase, under the tag rules for failpoint tests. Not done
  without that failpoint.
- HEAD 404 test for the single-attempt client (PR 3165 item 1): a second variant of
  `CASObjectStorageBackendS3.HeadOfAMissingKeyIsNotARequestError` (`src/IO/S3/tests/gtest_s3_expected_answers.cpp:1763`)
  with `single_attempt_control_plane = true`. It asserts that each variant ran its client profile. If it is red: fix
  it here when the fix stays inside the clone of the CAS single-attempt client; ask before a wider edit of
  `src/IO/S3`.
- `tests/integration/test_cas_request_window/test_paced_body.py:188` (PR 3174): pattern `failed to resume paced PUT`
  instead of `resume.*complete`, which matches the printed record.
- Labels of the old model "the manifest lands later" in tests: `gtest_cas_gc_pool_statistics.cpp:3641`, `:3690`,
  `:4333`, `:4343`, `gtest_cas_gc_fold.cpp:491`; the label `manifest lands` is generated at
  `gtest_cas_gc_pool_statistics.cpp:3884` and expected at `:3932`, and both change together.
- Format headers that say "an unknown word is `CORRUPTED_DATA`" get the exception for the hash algorithm.
- Backlog wording: [backlog](#backlog).

Dropped, no change: `wait_upstream_ok` fails on a first-attempt transient error (PR 3174 item 1).
`test_successful_retry_cannot_mask_failed_put` (`tests/integration/test_cas_request_window/test_paced_body.py:97`) and
the docstring of `wait_upstream_ok` (`tests/integration/helpers/cas_paced_body.py:145`) pin the strict behaviour. A
change needs a CI report of this control failing.

## Coverage of the review comments {#comment-coverage}

| PR | Comment | Where |
|---|---|---|
| 3122 | 1a: two missing runbook query scenarios | main spec, small items |
| 3122 | 1b: limits of `system.cas_log` | already in `debugging.md:278-279` and `:299`. No change |
| 3122 | 1c: queries with removed columns | none left |
| 3122 | 2: double `diskSnapshot` traversal | fixed in PR 3167 |
| 3122 | 3: merge order of clickhouse-regression PR 188 | a question about a merged pull request. No product work |
| 3133 | metrics of different pools aggregated | Prometheus dashboards group by `(namespace, chi)`. Native rules: B2. Left, documented in the README: two pools in one `chi`; a native endpoint without one `job` per pool |
| 3144 | 1: chain-end fallback and error classification | A1 |
| 3144 | 2: lost condemned rows | A2 spec |
| 3144 | 3: STOP and the rebuild queue | A3, A4 |
| 3144 | 4: `NULL` of the newest generation; grouping across pools | B1, B2 |
| 3144 | 4b: PromQL generation across disks | fixed in PR 3166; rules in B2 |
| 3144 | 5a: `std::move`, timing of the two-server test | checklist |
| 3144 | 5b: `is_leader` instructions | main spec, small items |
| 3165 | 1: HEAD 404 test covers the default client only | checklist |
| 3165 | 2: PR description | text of a merged pull request. No product work |
| 3166 | 1: a disk without statistics | B3 |
| 3166 | 2: extrapolated gaps | B4 |
| 3174 | 1: first-attempt transient error | checklist, dropped |
| 3174 | assertion matches the printed record | checklist |
| 3174 | 2: connection close in `_paced_body` | text of a merged pull request. No product work |
| 3174 | 3: 1 s margin in three controls | main spec, small items, own commit |

## Decisions stated in the specs, not open {#stated-decisions}

| Decision | Where | Reason |
|---|---|---|
| A2 is its own spec and pull request | main spec, A2 | its safety argument needs its own adversarial review |
| Two columns in `system.cas_gc`; status `Queued` kept | A4 | the queue is otherwise visible only in the log |
| `SYSTEM CAS FORGET` is not reordered | A3 | the decommission protocol stops GC after the fence on purpose |
| Native rules: one copy per pool with a `job` matcher | B2 | the documented convention; grouping `by (job)` edits about 40 rules and needs `job` to equal the pool |
| `CasPoolStatisticsMissing` is not changed | B3 | its leader prerequisite already gives the wanted silence |
| SQL panel 47 is not changed | B3 | it already shows `unknown` |
| `REBUILD FORCE` carries rows too | A2 spec | `FORCE` replaces a readable state; it does not distrust its rows |
| The unreachable chain-end branches of table 1 stay | table 1 | no user can reach them; an exception there would need a death test for unreachable code |

## Approaches considered and not taken {#rejected}

- **A1, read outside the `try`:** `walkRefChain` interleaves reads and decodes behind a visitor; splitting it is the
  CAS-635 refactoring. The conversion at the read boundary gives the same separation.
- **A1, conversion inside each request lambda:** it changes the retries of the three codes that the read loop takes
  for store answers, and the observer calls.
- **A1, a branch for the new code only in `classifyReadFault`:** every other classifier would take the code for a
  store answer and change write settlement and recovery.
- **A1, the new code at the three throw sites:** it edits `src/IO/S3`, misses a fourth site that appears later, and
  `emuMintToken` serves the write path too.
- **A1, every wire enum throws `UNKNOWN_FORMAT_VERSION`:** about 14 enums and their readers change for a defect in
  one; a damaged word in a ref log record would fail every rebuild.
- **A1, a cause enum with five values on `RefCursorResume`:** one reader exists, and it reads one value.
- **A1, no chain end at all, or only under a repair form:** main spec, open decision 1.
- **A3, a time limit for the rebuild:** a correct STOP covers the need, and a limit needs a resumable rebuild.
- **A3, serialize admission against a pending STOP:** main spec, A3.
- **B2, group every native rule `by (job)`:** see the stated decisions.
- **B3, a new tile and a new rule:** a rule of that name exists, and a tile beside panel 44 leaves panel 44 green.
- **B3, a live condition in `CasPoolStatisticsMissing`:** it changes no outcome (main spec, B3).
- **B5, one line per cluster that ignores the disk selection:** the SQL panel already follows the selection; a line
  per pool over the selected disks keeps both dashboards alike.

## Backlog {#backlog}

No task is closed by a claim here. Each row says what the change meets.

| Task | Met | Stays |
|---|---|---|
| CAS-636 | no field for a waiting request: A4. A dropped request known only from the log: A4. STOP behind START: A3 | START and a second REBUILD still wait behind a manual round; a restart loses the request; the count of lives that gave up a cursor (A2 spec); the dead precommit without a body (CAS-648). Open |
| CAS-637 | a store answer read as a broken record: A1 step 1. `UNKNOWN_FORMAT_VERSION` turned into a hold: A1 step 2, rebuild only | a lagging manifest `GET` read as "body absent"; the fsck late recheck. Open |
| CAS-649 | criterion 1: A1 step 3 and its rebuild test. Criterion 2: the part-read event and the relink | closes on merge when open decision 2 is taken as (a) |
| CAS-547 | nothing needed for the rebuild's prior-seal reader: `read_prior_seal` reads outside the `catch` and treats only undecodable bytes as an undecodable seal (`CasGc.cpp:7007-7027`) | proposed to close as stale, with this evidence |
| CAS-141 | nothing | its question (what evidence permits replacing a damaged state) is open decision 1 |
| CAS-506 | nothing | main spec, open decision 5 |
| CAS-648, CAS-634 | nothing | A2 spec, open decision 4 |
| CAS-635, CAS-638, CAS-133, CAS-33.3, CAS-144, CAS-145 | nothing | unchanged |
