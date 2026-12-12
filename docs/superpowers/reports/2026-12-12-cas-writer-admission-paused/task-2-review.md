# Task 2 review: resume a saved origin at the request boundary {#task-2-review}

Commits `7844147ca511` (prose fixes for Task 1 M1, M2) and `b81ffae68e87` (parent `fcb039724a3e`), worktree `cas-pr1`. Read-only review. No builds or test runs; gate logs read.

- **Spec compliance: ✅**
- **Quality: approve.** One Minor TEST finding (may be fixed in this task or batched with the next test-touching commit). Three Minor PROSE findings go to the deferred docs fixes.

| Severity | CODE/TEST | PROSE |
|---|---|---|
| Critical | 0 | 0 |
| Important | 0 | 0 |
| Minor | 1 | 3 |

## Binding requirements checked against the code {#binding-requirements}

| Requirement | Verdict | Evidence |
|---|---|---|
| `MountRequests` constructible only by `Pool` | ✅ | `CasMountRequests.h`: ctor private, `friend class Pool` only, copy ctor and copy assignment deleted (so no implicit move). `tests::MountAccess` is a friend of `Pool`, not of `MountRequests`, so it can only reach the existing instance (`MountAccess::requests`), not build one. |
| Member lifetime and init order | ✅ | `Pool`: `mount_domain` is declared before `mount_requests`, which is declared before `mount_requests_for_origin`. The init list follows that order. Destruction runs in reverse, so the `CasRequests &` never dangles. |
| `resume`: domain first, then the SAVED generation with the original liveness and pause | ✅ | `MountRequests::resume` calls `requireDomain`, then `plane.resume(origin.generation(), alive, pause)`. `CasRequests::resume` builds the op on the given generation without resampling. Pinned by `ResumeRejectsForeignAndExpiredOrigins` (after rearm, a resampling resume would make `head` succeed and send) and `CASRequests.ResumedMountKeepsItsLivenessAndPauseAcrossRetries`, which fails if either callback is dropped. |
| Foreign domain = `LOGICAL_ERROR`, both arms | ✅ | `MountRequests::requireDomain`. Release arm: `exceptionCodeOf == LOGICAL_ERROR` for both wrappers and both `requireCurrent`s, plus an empty journal. `DEBUG_OR_SANITIZER_BUILD` arm: `CASFenceGenerationDeathTest.ResumeRejectsForeignAndExpiredOrigins` with `CAS_EXPECT_DEATH`. The foreign open has the same generation and epochs (`ASSERT_EQ`), so only the domain tag can tell them apart. The foreign capture keeps its `MountDomain` alive, so the address cannot be reused. |
| Stale generation or deadline = 210, zero sends | ✅ | `requireCurrent` → `fence.check_or_throw` → `CasMountRuntime::checkFenceOrThrow`: lost latch, generation mismatch or `now >= deadline` → `throwCasTransientUnavailable` (210). The resumed `head` is refused by the engine gate. `CountingBackend::journal` records every verb, `Head` included, so `sends == 0` is not vacuous. Trip, rearm (with `mayMutate` as the live control) and exact deadline are each covered. |
| `requireCurrent` keeps expiry distinct from insufficient reservation | ✅ | It uses `check_or_throw`, not `admit(gen, needed_ms)`. The test sets deadline `now + 1`: `requireCurrent` passes while `resume(fresh).lostAdmission() == Lease`. At `now == deadline` both refuse. A version based on `admit` fails the first `EXPECT_NO_THROW`. A version that skips the deadline fails at `++now`. |
| Observe-only refuses every mutating verb before transport, reads allowed | ✅ | Every write transport in `CasRequests.cpp` sits in a guarded function. `backend->write` is in `writeLoop`, `remove` in `removeUnder` (reached only from `remove`/`removeCurrent`), plus `removeManyWriteOnce`, `removeManyIfTokensMatch` (purpose-aware `removeManyByConditional`, which the other overload forwards to) and `publish`. Each calls `requireWritable` first. `observe` is called only by `readModifyWriteImpl`, `settlingRead` (write path) and `CasHotKeys::hold`, so the check there stops the base read of RMW and hot-key writes. No pure read (`read`, `head`, `list`, `stream`, `probeSentinel`) reaches it. No transport call exists outside `CasRequests.cpp`. |
| …even at the initial deadline | ✅ | `ObserveOnlyDeniesEveryWriteVerb` exercises create, replace, both RMWs, hot-key submit, remove, removeCurrent, `removeManyWriteOnce` (valid write-once key), `removeManyByConditional` (valid token) and streamed publish. Every outcome other than `READONLY` fails, so a fence refusal cannot pass it vacuously. It then requires zero mutation counters and an empty journal. The red log shows 0 ≠ 164 on every verb. |
| Open and lease planes independent; `Probe` preserved | ✅ | `writable` defaults to `true`. Only `MountRequests::resume` lowers it. The capability probe op (`runCapabilityProbe` → `probeConditionalBatchDelete`) is not a resumed mount op. Retry subset, per-key answers and tokens are untouched: the only change in `removeManyByConditional` is the first-line check. |
| No integer bridge, no default origin, no new mutex | ✅ | The only projection is `origin.generation()` into `CasRequests::resume`/`check_or_throw` inside `MountRequests`. No lock added. |
| Test migration | ✅ | No `mountRequests()` left under `src/Disks/tests`. `TEST` counts per file are unchanged, except +1 each in `gtest_cas_requests.cpp` and `gtest_cas_bulk_delete_engine.cpp` and +3 lines (2 tests, one `#ifdef`-split) in `gtest_cas_fence_generation.cpp`. No assertion was removed or loosened. The three removed `EXPECT`/`ASSERT` lines were re-targeted verbatim. No request-count expectation changed. `admit()` → `resumeMount(capture())` only adds a fence check at capture. Every converted site runs on a live fence. Clocks, sleeps, reservations, hot-key instrumentation and `runRearmRace`'s `admitted()` observation use `MountAccess::mount`. `AnAdmissionStartingInsideTheLaneKeepsTheRow` now shares one captured origin between `lane_op` and the holder thread. Nothing in between changes the fence, so the test keeps its meaning. |
| Comments: why, no history, no task refs | ✅ (see P1–P3) | Eight added comment lines, none refer to plans, tasks or history. |
| M1, M2 from Task 1 | ✅ | M1: the friend comment now gives the purpose. M2: `MountIncarnation` has a header contract covering minting after validation, tag equality and deleted assignment (see P3 for one imprecise word). |

### Gate evidence (read, not rerun) {#gate-evidence}

- Red `build/cas_t02_red_IYtG0M.log`: foreign `0 ≠ 49` twice, then a non-empty journal. Observe-only: `0 ≠ 164` on every attempt. These are the expected failures.
- Green `build/cas_t02_green_oefixd.log`: 2/2 OK.
- Release `build/cas_t02_release_0LFJvT.log`: filter `CAS*:S3BulkDeleteFallback*`, `5783 tests from 414 test suites`, PASSED, 2 disabled. Count check: Task 1's 5780 / 415 included the staging control, which t02 omits (one test and its suite). 5779 + 4 new = 5783 and 415 − 1 = 414. All four new names are `OK` in the log.
- The log says `HEAD=7844147…`: the gate ran on the dirty tree. Touched-file mtimes (19:05:41) precede the green and release runs, and the working tree equals `b81ffae68e87` for every `src/` path.
- `git diff --check` is clean. Both commits carry `Signed-off-by`, and the subject matches the brief.

### Sanitizer sweep {#sanitizer-sweep}

Added throw assertions: `LOGICAL_ERROR` appears only in the release `#else` arm (`exceptionCodeOf`). The debug arm uses `CAS_EXPECT_DEATH`. All others expect 210 / `NETWORK_ERROR` (`throwCasTransientUnavailable`, engine give-ups) or `READONLY` (`requireWritable`). These codes match their throw sites. The death suite opens `Pool`s (not `DiskObjectStorage`) in the parent. `CASConfirmExactRefDeathTest` sets the precedent, and the pools' `ThreadFromGlobalPool` workers are joined on destruction.

## Findings {#findings}

### T1 · Minor · CODE/TEST: the test never makes domain-first order observable in `requireCurrent` {#t1}

`MountRequests::requireCurrent` correctly calls `requireDomain` before `fence.check_or_throw`. But `ResumeRejectsForeignAndExpiredOrigins` tests the foreign origin only while the fence is live and the generations are equal. In that state both orders give `LOGICAL_ERROR`. Swap the two calls and a foreign origin seen after a trip or rearm returns 210. That is the transient, retried class, instead of the exception the spec requires unconditionally. The test stays green. Fix: in both arms, after `store->tripMountLost()` (and/or after the rearm), assert `LOGICAL_ERROR` (release) or death (debug) for `requireCurrent(foreign)`. `resume` is unaffected, because `CasRequests::resume` does no check at construction.

### P1 · Minor · PROSE · IMPRECISE: "a resumed mount operation" also names the unrestricted integer resume {#p1}

`CasRequests.h`, `CasOperation::writable`: "Only a resumed mount operation inherits an observe-only open's restriction." `CasRequests::resume` on the mount plane also produces "a resumed mount operation". `CasRefLedger.cpp` calls it at about 30 sites, and all of them leave `writable == true`. The sentence holds only for `MountRequests::resume`. Name it: "Only `MountRequests::resume` carries an observe-only open's restriction; every other constructor leaves the operation writable."

### P2 · Minor · PROSE · IMPRECISE (omission): no header contract for the new boundary {#p2}

`Pool::resumeMount`, `Pool::requireCurrent` (`CasPool.h`) and `MountRequests::resume` / `requireCurrent` (`CasMountRequests.h`) have no per-method doc. The comment above them in `CasPool.h` was written for `mountRequests()`. The non-obvious contract is not stated at the call site:
- A foreign origin raises a `LOGICAL_ERROR` exception.
- A stale generation, lost latch or reached deadline raises 210.
- `requireCurrent` checks expiry but reserves no request time.
- On an observe-only open, the resumed operation refuses every write verb with `READONLY` before transport.

The reservation reason exists only in `CasPool.cpp` and in the `friend` comment. One or two lines on `MountRequests` would surface it.

### P3 · Minor · PROSE · IMPRECISE: "rebound to another mount" {#p3}

`CasMountIncarnation.h`, `class MountIncarnation`: "Copy assignment is deleted so a holder cannot be rebound to another mount." The case that matters is rebinding to the same open's successor after self-remount. That successor has the same domain, so it is not "another mount". Say "to another incarnation, including this open's successor after a remount."

## Notes, not findings {#notes}

- At this commit production has no `resumeMount` caller. Raw `mountRequests()` (9 uses in 5 production files) and the ledger's integer `mount_requests.resume` stay unrestricted on observe-only opens. The brief and plan assign hiding them and removing `Pool::mountRequests` to later tasks. That task's absence check should cover the 9 uses.
- On an observe-only op, `CasHotKeys::submit` enters the lane queue before `hold` reaches `observe` and refuses. No request is sent, but a contended key can make the refusal wait behind the current holder. This meets "before transport". Noted only for whoever moves the check later.
