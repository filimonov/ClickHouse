# Task 3 review: admit one storage snapshot {#task-3-review}

Commits `fb1714f8cb37` (Task 2 review minors) and `acea61ff08c9`, parent `b81ffae68e87`, worktree `cas-pr1`. Read-only review: no builds or test runs. Gate logs were read. The diff package matches `git diff -U10 b81ffae68e87..acea61ff08c9` byte for byte.

- **Spec compliance: ✅**
- **Quality: approve with minors.** One Minor TEST and one Minor CODE finding. Neither blocks the phase. Five PROSE findings go to the deferred docs fixes.

| Severity | CODE/TEST | PROSE |
|---|---|---|
| Critical | 0 | 0 |
| Important | 0 | 0 |
| Minor | 2 | 5 |

## Binding requirements checked against the code {#binding-requirements}

| Requirement | Verdict | Evidence |
|---|---|---|
| `beginAccess` copies both pointers under `pointer_mutex` and unlocks | ✅ | `snapshotPoolAccess` copies `cas_store` and `part_access` in one `lock_guard` scope. The hook and the null check run after unlock. |
| Sample the generation before accepting `Live` and finish afterwards | ✅ | `beginAccess`: `fenceGeneration()` → `classifyOperation` (lifecycle read) → `finishCapture(generation)`. `finishCapture` reads the epochs and then calls `checkFenceOrThrow(generation)`, with no resample. A trip followed by a rearm during classification sees `Live` but fails the check with 210. The successor is never accepted. |
| `resumeAccess` classifies the same snapshot and validates domain and fence | ✅ | The domain check (`belongsTo(*access.pool->mount_domain)`) throws `LOGICAL_ERROR`, then `classifyOperation(op, *access.pool)`, then `access.pool->requireCurrent(origin)`. All three use the single `access`. |
| One pointer snapshot per admission | ✅ | `beginAccess`, `resumeAccess` and `checkOpAdmitted` each call `snapshotPoolAccess` exactly once. `classifyOperation` takes the pool as an argument. |
| `TruthAbsent` distinct from a failed capture | ✅ | `nullopt` is returned only when `classifyOperation` returns `TruthAbsent`, which happens only for settled `Vanished*` with `Probe` or `Remove`. `finishCapture` and `requireCurrent` throw. `writeFile` uses `.value()` on `Write`, which never yields `TruthAbsent`. |
| Factory ungated, null pool loud | ✅ | `createTransaction` does not reach the gate (test: `EXPECT_NO_THROW(storage->createTransaction())` after `shutdown`). A null pool raises `INVALID_STATE` (668) through `throwStorageNotStarted` in `snapshotPoolAccess`. |
| `IdentityLost` 668, read-only, transient | ✅ | `classifyOperation`: `TransientNotLive` raises 210 through `throwCasTransientUnavailable`. `IdentityLost` and non-truth `Vanished` classes raise 668 through `throwIfLifecycleTerminal`. A new `checkNotReadOnly` on `Live` for `Write`/`Remove` covers transactions created before `startup` set `read_only`. `read_only` is written before the publish under `pointer_mutex`, and read only after a snapshot that saw the pool, so the read is ordered. |
| Staging capture uses the new gate | ✅ | `ContentAddressedTransaction::writeFile` calls `beginAccess(CasOpClass::Write)` once. The staging key uses `admitted.origin.writerEpoch()`. The finalize callback is `[pool, origin = admitted.origin] { pool->requireCurrent(origin); }`, which copies both the `PoolPtr` and the origin. Nothing dangles. |
| Transaction capture friendship removed | ✅ | `CasPool.h` now has only `friend struct tests::MountAccess` and `friend class DB::ContentAddressedMetadataStorage`. No `ContentAddressedTransaction` friend is left anywhere under `Pool/`, and the forward declaration was replaced. `captureMountIncarnation` and `finishCapture` have no caller outside `Pool`, storage and `cas_test_helpers.h`. |
| Original fence hook reachable once | ✅ | `incarnation_capture_hook_for_test` runs in `finishCapture`, once per `beginAccess`. In `StagingEpochMatchesAdmissionGeneration` it fires between sampling and validation, as the brief requires. The test file is unchanged. |
| Class-only gate kept for admin | ✅ | `checkOpAdmitted` is still public and still used by GC, FSCK and the transaction's other entries. |
| No new mutex across I/O | ✅ | No lock was added. Hooks run outside `pointer_mutex`. `swapMounts` locks two mutexes only in the test. |
| `LOGICAL_ERROR`: release and `CAS_EXPECT_DEATH` arms | ✅ | `ResumeKeepsClassAndPoolIdentity` is `CASOperationGateDeathTest` under `DEBUG_OR_SANITIZER_BUILD` and uses `exceptionCodeOf == LOGICAL_ERROR` in release. The Task 2 T1 fix has both arms as well. An existing death suite (`CASWiringOpsDeathTest`) already opens a storage in the parent. |
| Deterministic tests | ✅ | One thread. Hooks, `tryRemountOnce` and `setLifecycleForTest`. No sleeps. With a null context the pool runs no background watermark. |
| Comments: reason, no history | ✅ (see P1–P5) | None of the added comments refers to a plan, task or review. |

### Would the regressions fail on a regression? {#mutation-walk}

I traced each mutation to the assertion that catches it:

- Resample the generation after classification → `RearmBeforeLiveAcceptanceRefusesTheSample` gets code 0, not 210. The red log has the same failure from the emulated fixture.
- Take a second pointer snapshot in either gate → `pointer_snapshots == 1` fails. Both tests check it.
- Skip `requireCurrent` in `resumeAccess` → `resume(Probe, saved)` after the rearm returns a value and `expectThrowsCode(210)` fails.
- Run `requireCurrent` before classification → with the latch lost and `IdentityLost` set, 210 is returned instead of 668. With `Vanished`, the 210 escapes where `nullopt` is expected.
- Check the domain after classification → the foreign pool forced to `VanishedReplaced` answers `nullopt` instead of `LOGICAL_ERROR`. The `Write` foreign case alone would not catch this, because `Pool::requireCurrent` also checks the domain. The `Probe` case is the one that discriminates.
- Swap the two checks inside `MountRequests::requireCurrent` (Task 2 T1) → the new post-trip foreign assertion gets 210 instead of 49. This is confirmed by `cas_t02minor_red_XkEOvO.log`.
- Drop the read-only check for `Write` → the `CASWiringReadOnly` early transaction opens without `READONLY`. The extended red log shows `expected DB::Exception`.

The red fixture emulated the gates, because the private gates did not exist yet. The final tests call the production gates. The walk above stands in for a red run on the final test text.

### Gate evidence (read, not rerun) {#gate-evidence}

- Release `build/cas_t03_release_LI1m94.log`: 5786 tests from 415 suites, all passed, `GTEST_EXIT=0`. All five named cases are `OK`. The log header says `HEAD=fb1714f8…` because the run used the uncommitted tree. Every touched `src/` file has mtime 19:33:25 or earlier. Green finished at 19:35 and release at 19:37. The working tree equals `acea61ff08c9` for `src/`.
- Red `cas_t03_red_3sWIWW.log` (2/3 failed) and `cas_t03_red_HZ6hy4.log` (3/4 failed): the failures match the report.
- Both commits have `Signed-off-by`. `git diff --check` is clean.

### Sanitizer sweep {#sanitizer-sweep}

- `gtest_cas_operation_gate.cpp`: `LOGICAL_ERROR` appears only in the release `#else` arm. Every other expectation is 210 or 668, which match `throwCasTransientUnavailable`, `checkFenceOrThrow`, `throwStorageNotStarted` and `throwIfLifecycleTerminal`.
- `gtest_cas_fence_generation.cpp`: the new assertion is split by `#ifdef`.
- `gtest_ca_wiring.cpp`: the new `expectThrowsCode(READONLY)` matches `checkNotReadOnly`. The other `EXPECT_ANY_THROW`/`EXPECT_THROW` hits are older code under existing `#else` arms.
- The unchanged staging test has `EXPECT_THROW(..., DB::Exception)`. Its throw site is 210, not `LOGICAL_ERROR`, so it is safe in every build.

## Findings {#findings}

### M1 · Minor · CODE/TEST: the `Remove` arm of the new read-only check is untested {#m1}

`classifyOperation` now refuses both `Write` and `Remove` with `READONLY` on a `Live` observe-only storage. Only `Write` is pinned, through `writeFile` in `CASWiringReadOnly.ObserveOnlyOpenReadsButRejectsWrites`. No test reaches a `Remove`-class gate on an early transaction. The gated entries are `ContentAddressedTransaction::removeDirectory`, `removeRecursive`, the `Remove`-gated unlink path and an empty `commit`. Dropping `|| op == CasOpClass::Remove` keeps the whole suite green.

The arm matters. `removeRecursive` and `dropNamespace` apply their ref mutations immediately. The raw `mountRequests()` uses still write on observe-only opens until the later adapter task (Task 2 review note), so for an early transaction this check is the only refusal before transport.

Fix: in the same wiring test, also call `removeRecursive` (or `removeDirectory`) on the early transaction and expect `READONLY`.

### M2 · Minor · CODE: the storage friendship is wider than the two gates it exposes {#m2}

`ContentAddressedMetadataStorage.h` adds `friend class ContentAddressedTransaction;` in place of the removed `Pool` friendship. The transaction needs only `beginAccess`, `resumeAccess` and the `AdmittedAccess` type. The friendship also gives it the following, with nothing documenting or limiting the access:
- `cas_store`, `part_access` and `pointer_mutex`;
- `snapshotPoolAccess`, which skips the terminal check;
- `classifyOperation`;
- the test hooks.

The friendship on `Pool` used the same pattern, and Task 1's review asked for it to be removed. Here it has moved one class up and grown wider.

Fix, cheap now or placed in Task 50's absence check: make the two gates public behind a passkey type that only `ContentAddressedTransaction` can construct, or move them into a small friend-only accessor struct. A comment alone is not enough.

### P1 · Minor · PROSE · FALSE: `Pool::fenceGeneration` / `checkFenceOrThrow` header {#p1}

`CasPool.h`, block "fence-generation admission": "Forwarders used directly by the S3-native staging-buffer finalize (`ContentAddressedTransaction::writeFile`)". After this diff `writeFile` uses neither. Its finalize calls `requireCurrent(origin)`. `checkFenceOrThrow(uint64_t)` has no production caller. `fenceGeneration` is used only by `ContentAddressedMetadataStorage::beginAccess`. Say what the forwarders serve now. Better, let Task 50 delete the integer `checkFenceOrThrow` (see Notes).

### P2 · Minor · PROSE · IMPRECISE: the `Pool` friend comment names only half its use {#p2}

`CasPool.h`: "Storage must sample before accepting `Live` and finish the same capture afterwards." `resumeAccess` also reads the private `mount_domain` through this friendship for the foreign-origin check. Add "and check an origin's domain before classifying". A public `Pool` predicate for the domain would avoid the private read altogether.

### P3 · Minor · PROSE · IMPRECISE (omission): no contract on `beginAccess` / `resumeAccess` {#p3}

`ContentAddressedMetadataStorage.h`: "Only probes and removes on a settled vanished pool return empty. Failed captures throw." It does not say:
- `resumeAccess` raises `LOGICAL_ERROR` for an origin from another pool open, even a vanished one;
- `beginAccess` samples the generation before classification, so a remount during classification is refused with 210;
- in `resumeAccess`, classification precedes the fence check, so 668 or `nullopt` wins over 210.

These are the non-obvious rules a Task 26 caller needs at the call site.

### P4 · Minor · PROSE · IMPRECISE (omission): the mount plane lost its description {#p4}

`CasPool.h`, "the three request planes": the paragraph describing the mount plane was replaced by the `resumeMount` contract. `mountRequests()` is now undocumented, while the lease and open planes keep theirs. Put one line back on `mountRequests()` (the durable writes whose right to land is this node's mount lease), or fold it into the heading. That holds until Task 50 removes the accessor.

### P5 · Minor · PROSE · FALSE (older text, sibling copies): "transient throws 668" {#p5}

This diff corrected the `checkOpAdmitted` header to "`TransientNotLive` throws `NETWORK_ERROR` (210)". The same false claim is still in its siblings. The code throws 210 through `throwCasTransientUnavailable`:
- `ContentAddressedTransaction::commit`: "Both throw 668 while the backing is uncertain (transient / IdentityLost)."
- `ContentAddressedTransaction::createDirectory`: "668 while uncertain".
- `ContentAddressedTransaction::removeDirectory` and `removeRecursive`: "a transient / IdentityLost disk throws 668".
- `ContentAddressedMetadataStorage::prepareAdoptFromManifest`: "668 while uncertain".
- `ContentAddressedMetadataStorage::runOneGcRoundForTest`: "an uncertain one throws 668".
- `ContentAddressedMetadataStorage::gcStart`: "typed 668 / [D5]" for transient.

Retract all copies in one pass.

Error-message nits for the same pass:
- `classifyOperation` still says "checkOpAdmitted must not be called for the Factory class" and "checkOpAdmitted: unreachable" when it is reached from `beginAccess`/`resumeAccess`.
- `checkNotReadOnly("writes")` renders as "writes is rejected".

## Notes, not findings {#notes}

- **Placed elsewhere:**
  - The S3 path of `writeFile` takes two more pointer snapshots after admission, through `buildS3StagingBlobHeader` and `stagingKey`, which both call `store()`. The verbatim finalize callbacks re-snapshot through `metadata_storage.store()`. Tasks 27 and 32 own these.
  - The finalize-time `requireCurrent(origin)` callback has no end-to-end test through `writeFile`. The `CASFenceGeneration` finalize tests build their own integer lambda. Task 27's `LatePartFinalizeCannotAllocateOrStage` and `StaleAbortLeavesOnlyItsOriginalKey` are the placement.
- **Integer bridge left behind:** `Pool::checkFenceOrThrow(uint64_t)` is now used only by `gtest_cas_fence_generation.cpp`. Task 50's absence check should cover it together with the 9 raw `mountRequests()` uses carried from Task 2.
- **Fail-closed widenings, consistent with the spec:**
  - Every `writeFile`, verbatim and local included, now validates the fence and deadline at open through `finishCapture`. A `Live` pool in the `lease_expired` window now refuses at open with 210 instead of at transport.
  - An empty `commit` (`Remove` class) of a transaction created before `startup` on an observe-only disk now throws `READONLY` instead of being a no-op. After `startup`, `createTransaction` already refuses on such a disk.
- **What `pointer_snapshots` counts:** calls to `snapshotPoolAccess`, not `pointer_mutex` acquisitions. A future direct read of `cas_store` in a gate would not be counted. That is acceptable for this task.
- **Unrun arms:** the debug and sanitizer arms `CASOperationGateDeathTest.ResumeKeepsClassAndPoolIdentity` and `CASFenceGenerationDeathTest.ResumeRejectsForeignAndExpiredOrigins` have not run yet. The phase-end ASan gate must select both.
