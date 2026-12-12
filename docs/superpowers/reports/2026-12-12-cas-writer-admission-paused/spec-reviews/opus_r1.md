# Review r1: CAS writer admission across self-remount (spec_r1.md)

Reviewer: Opus. Read-only. Code at `cas-pr3011-rework` HEAD `e33792c213b1`. Code cites give the symbol and the line at that HEAD.

## Verdict: READY WITH FIXES

The core holds: one immutable origin per operation, a final check under a reservation, and a remount probe after its own trip. I found no write path that escapes the inventory. The fixes cut scope (I1, I2, I4), make the remount retry match the new wait (I3), and add the missing user-visible section (I5). No Critical findings.

## What I checked and found correct

- **The probe ordering (spec line 77) is correct.** `tripFenceState` (`CasMountRuntime.cpp:153`) is an `acq_rel` CAS loop on every trip. The remount thread runs it at step 0 of `Pool::tryRemountOnce` (`CasPool.cpp:1530`), before the probe. Both reserve and probe are RMWs on the same counter, so they are totally ordered. If reserve comes first, the probe sees a count above zero, unless that reservation already ended, and then its send came before the rearm. If the probe comes first, reserve reads from the probe's release RMW, synchronizes with it, and its later fence load sees the trip or a newer generation. A plain load on either side would allow store-buffering. The spec says so.
- **The gap the spec names is real.** `CasOperation::writeLoop` calls `gate`, then `observer.on_write_attempt`, then `send_attempt` (`CasRequests.cpp:1347-1367`). Nothing orders the send against a later rearm.
- **Write-path inventory: no missing path found.** I listed every `create` / `replace` / `readModifyWrite*` / `submit` / `publish` / `remove` / `removeCurrent` call in `Pool/`, `Parts/`, `Backend/CasHotKeys.cpp`, `Tools/CasDecommission.cpp` and `Gc/CasOrphanManifestSweep.cpp`. I also listed the direct `IObjectStorage` writes: `T:287`, `T:1257`, `S:2306`. Each one maps to a row from 1 to 66. `CasHotKeys::submit` writes on the caller's own operation and thread and merges no other caller's decision (`CasHotKeys.h` class comment), so it is not a transfer path.
- **The lock order is fine.** The probe takes no lock. `remount_attempt()` runs outside `driver_mutex` (`CasMountRuntime::remountLoop`). A reservation covers only the transport call, so no reserved thread waits on anything the remount holds.

## Critical

None.

## Important

### I1. Reserving body requests breaks the time bound and can stall remount for as long as a slow upload runs. CODE/TEST (design). Line 81 as written is FALSE.

- **Spec:** line 81 ("One attempt can delay a claim at most until its existing per-attempt deadline"), line 82 ("Body requests retain the disk's `request_timeout_ms`"), lines 86-87 (reserve per multipart, stream and staging request).
- **Evidence:**
  - `ObjectStorageBackend::blobPublicationWriteSettings` (`CasObjectStorageBackend.cpp:905`) sets no `object_storage_attempt_timeout_ms`. Its comment says "Requests keep the storage's own request timeout, which a body upload needs."
  - The S3 request timeout is a per-socket-operation timeout, not a deadline: `withSendTimeout` and `withReceiveTimeout(requestTimeoutMs)` (`src/IO/S3/PocoHTTPClient.cpp:215-216`).
  - So a single-part `PUT` or one multipart part keeps its reservation for as long as bytes keep moving.
- **Failing scenario:**
  1. The link degrades. This is the usual reason a lease is lost.
  2. A merge is uploading a 64 MiB part at 200 KiB/s.
  3. The renewal fails, and the remount trips and probes. The probe sees `Busy` and the attempt returns false.
  4. `remountLoop` doubles `backoff_ms` up to 30 s (`CasMountRuntime.cpp:977-987`). Every later probe while that part is in flight is also `Busy`.
  5. All this time the fence stays closed. Every mount-plane read and write refuses, because `refusedReadAttempt` gates reads too.
  6. Availability now depends on the slowest stale upload, not on the lease.
- **Smallest change:** reserve only requests that go through the control path: `writeLoop` (which includes `CasHotKeys::submit`) and `removeUnder`. Those carry `attemptEnvelopeMs`. Give bodies a check without a reservation (I2). Then correct line 81 to say the bound holds for control requests.

### I2. Body and staging requests need a check, not a reservation. That removes every upstream change. CODE/TEST (design). Answers questions 3b and 3c.

- **Spec:** lines 84-87, rows 3, 5 and 25, and the "Blob `PUT`" and "Direct staging" rows of the lost-reply table (lines 100 and 102).
- **3b, "does it keep the guarantee":**
  - **The literal wording: no.** A thread that passed the check before the trip could still submit a blob `PUT` after the rearm.
  - **The safety the wording exists for: yes, by the spec's own table.**
    - Line 100 makes a late blob `PUT`, native copy or multipart completion harmless. The reasons are fresh envelopes, digest identity, and "publication alone grants no ref".
    - Line 102 makes a late staging upload or delete harmless. The reason is that the epoch plus a random suffix isolates the key.
    - Neither argument depends on when the request arrives, so whether it is late by network delay or by a thread pause changes nothing.
    - The number of stale body requests is the same with or without a reservation. The existing per-request `gate` (and `refusedReadAttempt` for `publish`) still refuses every request that starts after the trip. Only the request already in progress at the trip can land after the rearm.
  - **What is lost:** the wording, which needs the owner's sign-off on "no new authoritative request", and nothing else. Leaked bodies and staging debris stay as they are today: one object per stale in-flight request.
  - **What is gained:** no Busy stall from body traffic (I1), no upstream threading, and no per-call-site classification. The rule becomes "control-path requests reserve, bodies check".
- **3c, which upstream changes are required:**

  | File | Required by the spec as written? | Required after this fix? |
  |---|---|---|
  | `src/IO/WriteBufferFromS3.cpp` | Yes: per-part reservation, both `preFinalize` paths. | No. |
  | `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp` (`:117,303,689`) | No. These lines only show that `addOperation` routes eagerly and that `tryCreateWriteBuffer` / `commit` run before startup. The binding lives in the CA transaction. | No. |
  | `src/Storages/MergeTree/DataPartsExchange.cpp` | No. Line 127 says "preserve". | No. |
  | `src/Disks/IO/WriteBufferInlineOrBlob.cpp` (`:25-34`) | No. `create_underlying` and the finalize callback are CA lambdas built in `T:1155,1168,1297`. They can capture the origin. | No. |
  | Missing from the spec: `src/IO/WriteSettings.h` (callback field), `S3ObjectStorage::writeObject` / `copyObject` pass-through, `src/IO/S3/copyS3File.cpp` (line 86 says "copies"; the native copy goes through `copyS3File`, `S3ObjectStorage.cpp:1043,1122`), and the `WriteBufferFromS3` task tracker for parallel part uploads | Yes. A per-request reservation cannot reach these senders without them. | No. |

- **The existing hook already covers bodies.** `makeUploadGuard` (`Backend/CasUploadGuard.cpp:44`) wraps the body throttler and runs `stop()` around every `throttle` call by the sender. `BodyGuardScope::forKey` already binds it for blob publication (`CasPartWriteTxn.cpp:531`, `ObjectStorageBackend::publish`) and for S3 staging (`T:1256`). Put `requireCurrent(origin)` into that `stop`. A stale body then aborts at the next send-budget refill without any upstream change. Keep `check_fence_before_finalize` (`CaContentWriteBuffer::finalizeImpl`) for the staging completion.
- **Smallest change:**
  - Replace lines 86-87 with "bodies and staging: `requireCurrent(origin)` through the `makeUploadGuard` stop hook and before `finalize`. No `MountAttempts`."
  - Drop `reserveStagingWrite`, the `T:2327` callback and the `WriteBufferFromS3` edits.
  - Keep row 5's guarded deletes as check-only.
  - Ask the owner to restate the guarantee as "no new authoritative request", with bodies, unique manifest creates and private staging named as exempt and the reason given.

### I3. `Busy` feeds the exponential failure backoff, so a sub-second drain costs from 1 s to 30 s of closed fence. CODE/TEST (design).

- **Spec:** lines 74-75 ("On `Busy` return false immediately", "retries on the existing schedule of 1, 2, 4, 8, 16, then 30 seconds"), line 81 ("Remount never waits for the count to drain").
- **Evidence:**
  - `remountLoop` treats any false as a failure. It waits `backoff_ms` and doubles it (`CasMountRuntime.cpp:973-987`).
  - The probe samples the counter once. A refused post-trip reservation increments it briefly too (line 69 increments before the check), so even a pool with no real in-flight work can probe `Busy`.
  - With I1 unfixed, a single upload drives the backoff to 30 s. With I1 fixed, every reserved request ends within about one `attemptEnvelopeMs`, yet the schedule still charges at least 1 s, then 2 s, then 4 s.
- **Smallest change:**
  - After I1, a reservation is bounded by one control envelope. Let the attempt re-probe for up to one `attemptEnvelopeMs` at a short fixed interval, through the injected clock or sleep, before returning false.
  - A `Busy` return must not advance `backoff_ms`.
  - State how `Busy` is reported. Today it would count as `CASRemountFailed`, and `monitoring.md` defines that counter as "a named step exception or a step that returned transiently". It needs its own `mount_remount` outcome or its own counter, and a `system.cas_mounts` `lifecycle_reason`.

### I4. The "private debris collector" mints fresh authority for old work, which contradicts the decision and is not needed. CODE/TEST (design).

- **Spec:** line 49 (mint site "the private debris collector"), line 138 ("After supersession allow a fresh disposal decision ... under a newer armed epoch"), row 33.
- **Evidence:**
  - The headline is "no work admitted under an earlier incarnation submits a new storage request". A stale build's destructor that `HEAD`s and `remove`s after the rearm under a fresh mint is exactly such a request.
  - The code says the request is unnecessary. `PartWriteTxn::cleanupStagedManifestDebrisBestEffort` (`CasPartWriteTxn.cpp:1409`): "a missed object is benign — the namespace-scoped orphan sweep reclaims it".
  - The orphan floor already makes old-epoch builds eligible once the lease shows a newer epoch (`buildPrefixEligibleUnderFloor`, `Gc/CasOrphanManifestSweep.cpp:550-562`: `floor->writer_epoch > build_prefix.writer_epoch` returns true).
- **Cost:** one of five mint sites, a new "newer armed epoch of the same pool" predicate with no accessor today (I6, item 3), forced orders to cover it, and an exception to the rule a reviewer must re-derive every time.
- **Smallest change:** debris cleanup uses the build's origin and refuses after supersession. Leave the objects to the orphan sweep (row 61). Delete the collector from line 49, line 138 and row 33.

### I5. The spec does not state what users see when a transaction straddles a remount. CODE/TEST (design + docs). Answers question 4.

- **Spec:** line 11 ("Commits can still be partial. Retry refused work in a new transaction"), line 337 (documents only the lost-reply limit, in `namespaces.md`).
- **Evidence:**
  - Refusals are `NETWORK_ERROR`: `throwCasWriteRetryLater` and `throwCasRequestRetryLater` (`CasRequests.cpp:99,110`), and `RefAdmissionRefusedException` carries the same code.
  - While the pool is `TransientNotLive`, `checkOpAdmitted` refuses every class, reads included, through `throwCasTransientUnavailable` (`ContentAddressedMetadataStorage.cpp:1301`).
  - I1 and I3 lengthen that window.
- **Gap:** for each operation, the spec must say what it sees, who retries, and what may already be durable:
  - `INSERT`: the client gets `NETWORK_ERROR`, and the client retries. A multi-partition `INSERT` can be partly published (backlog R2-9), and a plain-MergeTree retry duplicates the published parts unless `non_replicated_deduplication_window` is set.
  - Merge and mutation: the scheduler retries. A mutation shows the error in `system.mutations.latest_fail_reason`.
  - Fetch and relink: the replication queue retries. `CaRelinkPromote::Unresolved` applies.
  - `ALTER` that rewrites namespace files: which files can already be durable.
  - `DROP TABLE` / `DETACH` / `RENAME` (`dropNamespace`, `moveDirectory`): partial removal, and that an Atomic database's delayed drop task retries.
  - `SELECT`: refused while the fence is closed.
- **Smallest change:** add a "User-visible behaviour" table with the rows above. Add `docs/en/antalya/cas/architecture/mounts-and-leases.md` (self-remount section), `operations/troubleshooting.md` and `operations/monitoring.md` (the `Busy` outcome, I3) to the documentation list.

## Minor

### M1. Reserving reads (line 84) adds no safety and adds `Busy` triggers. CODE/TEST (design). Answers question 3a: not needed.

- **Evidence:**
  - Reads already refuse once the fence moves. `CasOperation::readLoop` calls `refusedReadAttempt`, which calls `gate`, which calls `fence.admit(admitted_generation, ...)` and returns `LostOrRearmed` (`CasRequests.cpp:508-534`) before every attempt and every reissue.
  - A read applies nothing. A decision taken on it reaches the store only through a write, and that write is reserved.
  - A settling read that runs after the rearm can only report an outcome. Any next step is a write, which is refused.
- **Change:** split `readLoop` only so that `removeUnder` and `removeManyWriteOnce` reserve. Drop "Guard mount-bound reads too, including probes, pages and settling reads."

### M2. The new `CaWriterAdmission.tla` is not worth its cost. CODE/TEST (model). Answers question 5.

- **Evidence:**
  - Every hole in rounds 1-6 (the `CONTEXT.md` table) was a path that re-sampled or never carried the origin. That is a code-coverage property, which the required signatures (lines 150-205) and the grep audit (line 336) enforce. A model with two writers and one slot encodes coverage by construction, so its sabotage configs (line 330) prove only that the model notices its own mutations.
  - The protocol-level part is "reserve before check, probe after trip". That is a few lines under sequential consistency. Its real subtlety is the C++ memory order (line 77), which TLA+ cannot check.
- **Change:** drop `CaWriterAdmission.tla`. Add one action to `CaDiskLifecycle.tla`, a busy probe between `RStep0` and claim with `RAttemptFail` on busy, and keep `TripDuringAttemptSurvives`. That checks "no claim past a busy probe" and "a trip after the probe still defeats rearm" at a small cost.

### M3. "Verify backoff" (line 321) needs a clock that `remountLoop` does not have. TEST.

- **Evidence:** the backoff wait is `driver_cv.wait_for(lock, std::chrono::milliseconds(backoff_ms), ...)` on real time (`CasMountRuntime.cpp:976`). A test that verifies the 1 s / 2 s schedule waits in real time, and line 309 forbids that.
- **Change:** name an injected wait function for the remount backoff, like `wait_sleep_fn` in `CasMountRuntime::Config`. Or, after I3, assert only that a `Busy` return does not advance `backoff_ms`.

### M4. `std::call_once` holds the binding across the capture hook. CODE/TEST (design).

- **Evidence:**
  - Line 56 uses `std::call_once` for the first admission. Line 51 says "Hold no lock across hooks or I/O".
  - `captureMountIncarnation` runs `incarnation_capture_hook_for_test` (`CasPool.cpp:698`) inside that callable, and `call_once` blocks other callers of the same transaction until it returns.
  - A forced-order test that parks in the hook while a second thread uses the same transaction deadlocks. The first row of line 313 asks for exactly "two first openers".
- **Change:** say that the second opener blocks by design, or bind with a CAS on an `std::atomic` pointer to an immutable origin, which keeps no lock across the hook.

### M5. Places where an implementer would have to guess. Clarity; label per item.

1. **Line 84, "mount-bound reads":** whether a stream body (`AdmittedBodyReadBuffer::nextImpl`) is reserved per refill or only at open. M1 makes this moot. PROSE, IMPRECISE.
2. **Lines 86-87, how the callback reaches the S3 sender:** which struct carries it and which files change. See I2. I2 makes this moot. CODE/TEST.
3. **Lines 133 and 138, "strictly later armed epoch":** the fence holds generations, not epochs. No accessor gives the epoch of the last successful arm; `liveEpochPair` is published before the arm. Name the accessor and its ordering with the rearm. I4 removes the line 138 use. CODE/TEST.
4. **Line 131, "Pending duties retain the floor":** this holds only within one writer epoch. After a remount, `buildPrefixEligibleUnderFloor` makes every old-epoch build eligible regardless of its pending duties. PROSE, IMPRECISE.
5. **Line 60, `AdmittedRenewerCall`:** a new type with no declaration. Every other new type gets a table. CODE/TEST.
6. **Line 56, the `DiskObjectStorageTransaction.cpp` lines:** say "no change" explicitly. Line 58 needs the same for `WriteBufferInlineOrBlob.cpp`. PROSE, IMPRECISE.
7. **Line 27, "Move `class MountIncarnation final` from `Pool/CasPool.h:369`":** today it is an aggregate `struct` with two fields. Say it is replaced, not moved, because every designated-initializer construction site (for example `captureMountIncarnation`) must change. PROSE, IMPRECISE.

## Answers to the coordinator's questions

| Question | Answer |
|---|---|
| 3a, reserve reads | Not needed. Reads are already fence-gated per attempt against the admitted generation and apply nothing (M1). |
| 3b, reserve only authoritative effects | Keeps the safety, by the spec's own lost-reply table, whose arguments do not depend on timing. It changes the literal wording, so it needs the owner's sign-off. Nothing else is lost. It removes the Busy stall from body traffic and all upstream threading. Use the existing `makeUploadGuard` stop hook for the check (I1, I2). |
| 3c, upstream files | None of the four listed files needs a change once I2 is applied. As written, the spec also needs `WriteSettings.h`, `S3ObjectStorage.cpp`, `copyS3File.cpp` and the `WriteBufferFromS3` task tracker, and it does not list them (I2). |
| 4, user-visible behaviour | Missing (I5). |
| 5, tests and model | The forced orders are well chosen and sleep-free, except the backoff check (M3). The new TLA+ model costs more than it can show (M2). |
