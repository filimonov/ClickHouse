# Task 4 review: bind resident and cold ref tables {#task-4-review}

Commits `fc918b89e132` (Task 3 review minors) and `64aa19205576` (Task 4), parent `acea61ff08c9`, worktree `cas-pr1`. Read-only review: no builds or test runs. Gate logs were read, not rerun. The working tree `src/` equals `64aa19205576` (`git diff 64aa19205576 -- src/` is empty). Citations are by symbol.

- **Spec compliance: ✅**
- **Quality: approve with minors.** Two Minor CODE findings, no TEST findings. Three PROSE findings for the deferred docs fixes.

| Severity | CODE/TEST | PROSE |
|---|---|---|
| Critical | 0 | 0 |
| Important | 0 | 0 |
| Minor | 2 | 3 |

## Binding requirements checked against the code {#binding-requirements}

| Requirement | Verdict | Evidence |
|---|---|---|
| `RefTableRuntime` holds `const MountIncarnation origin` | ✅ | `admitted_fence_generation` is gone. Integer consumers project `rt->origin.generation()`: recovery, epoch open, chunk commit, snapshot publish, `pinnedTableRetired`, the test accessor. |
| Ledger takes `MountRequests &` first, `CasRequests & raw_mount_requests_` second | ✅ | `CasRefLedger` constructor. `Pool` passes `mount_requests_for_origin, mount_requests`. |
| Produces signatures | ✅ | `acquireReadableRefTableRuntime(origin, ns)`, `acquireRefTableRuntime(origin, life, observed_removing, admission, kind)`, `resolveRefOnRuntime(origin, ...)`. `Pool` and ledger `resolveRef`, `resolveRefPinned`, `listRefs`, `hasAnyRefWithPrefix` take `origin` first, with the trailing defaults kept. `RootMutationOrigin` is renamed `source`. |
| Every acquisition caller passes an origin | ✅ | All callers of `acquireReadableRefTableRuntime`, `acquireMutableRefTableRuntime`, `acquireRefTableRuntime` and `namespaceLifeAdmittedAt` pass the caller's value: read, presence probe, mutable, snapshot, `forceWedgeForTest`, both `dropNamespace` overloads. No path samples `fence_generation_fn` to authorize an install. `dropNamespaceImpl`'s `mount_requests.admit()` (a fresh sample that authorized work) became `resume(origin)`. |
| Stale origin refused before install | ✅ | `acquireRefTableRuntime` refuses at entry with `refuseUnlessAdmitted(mount_requests.resume(origin))`. Under `ref_queue_mutex` it runs `requireCurrent(origin)`, then checks `ref_name_slots_epoch`, `retirements`, `life` and `origin`, and only then sets `slot.current`. A remount clears slots and bumps the slot epoch under the same mutex, so a cold install that crossed a remount is refused even without the fence check. |
| Resident and refreshed paths | ✅ | The resident read hit runs `resume(origin)` and `requireAttachedRuntime` under the same `ref_queue_mutex` section that reads the slot. `namespaceLifeAdmittedAt` re-checks after the reconcile read, after the refresh lookup and under `state_mutex` after recovery. `namespaceStillLogicallyPresent` re-checks under both locks. |
| Re-check after observations and lock waits | ✅ | `acquireRecoveredReadTable` re-checks after recovery and after the stale-precommit sweep. `resolveRefOnRuntime`, `listRefs` and `hasAnyRefWithPrefix` re-check under `state_mutex`. `dropNamespaceImpl` re-checks after the `removal_attempt_active` wait and under `state_mutex`. |
| `runtimeStillAttached` needs no slot-identity read | ✅ | Walked every detach path. `invalidateRemovedCatalogLife` sets `catalog_life_invalidated` under `state_mutex` before it resets the slot. `quiesceRefTablesForRemount` sets `superseded_by_remount` before `ref_name_slots.clear()`. `enforceRefTableCacheBudget` evicts only at `use_count() == 1` under `ref_queue_mutex`, so a held runtime is never evicted. The claim in the comment holds. |
| `ColdAdmission` survives slot clear; missing names not created | ✅ | `beginColdAdmission`, `releaseColdAdmissionLocked` and `eraseNameSlotIfUnusedLocked` are unchanged. A throw under the lock leaves release to the caller's guard after the `lock_guard` unwinds. |
| Outer adapters capture once | ✅ | The non-origin `Pool::resolveRef`, `listRefs`, `hasAnyRefWithPrefix`, `resolveRefPinned`, `namespaceLife`, `namespaceFilesLifeIfReadable`, `namespaceStillLogicallyPresent` call `captureMountIncarnation()` once. `mutateRefsAfterWriterCleanup` captures before `drainWriterCleanupDuties` and passes the same value to the drain's `appendRefOpsIfBorn` and to the mutation. |
| No integer bridge, default origin or manufactured origin | ✅ | No defaulted `origin`. `MountIncarnation` is still minted only by `Pool`. The raw plane is used only where the brief allows: recovery, wedge, epoch open, chunk commit, snapshot publish, `cancelIdleOwnCreatingRows` and `resolveNamespaceLife`. These are later tasks. |
| No new mutex across I/O | ✅ | No lock was added. `requireCurrent` → `CasMountRuntime::checkFenceOrThrow` → `readFence` reads atomics and the boot clock. It is called under `ref_queue_mutex` and `state_mutex`. Nothing takes a lock inside it. |
| Fixture conversions | ✅ | Every direct `resolveRef`, `resolveRefPinned`, `listRefs` and `hasAnyRefWithPrefix` call in `src/Disks/tests` passes an explicit origin. Each capture is from the pool it is passed to. Thread readers capture in the lambda's capture list before launch. Every `EXPECT_*THROW` or `expectThrowsCode` that wraps an inline `MountAccess::capture` was checked. In each one the fault fires inside the call, after the capture, so none passes on a throw from the capture itself. |
| `ManualDetachedLedger` | ✅ | `openDetachedLedgerPool` sets the backend attempt timeout before `Pool::open`. The ledger gets `MountAccess::requests/mount(*pool)`, the pool's layout, budget, fence generation and boot clock. The virtual retry clock and manual dispatch stay. `initializeEmptyForNewPool` is gone, so the catalog is not bootstrapped twice. `publishRef` builds its manifest ref at `origin.writerEpoch()`. |

### Regression `OldLookupCannotAcquireSameLifeAfterRearm` {#regression}

The brief's assertions are all present: `code == 210`, `new_installs == 1`, `old_recoveries == 0` and zero catalog `GET`/`HEAD` after `resetCounts`. That count includes the parked reader's requests after release. The test also checks the actual trip, the rearm, `writerEpoch + 1`, the same life and manifest, zero `_ckpt` reads by the old reader and an unchanged replacement runtime identity. It parks at five points: resident hit, cache miss, first observation, catalog refresh and cold install. Every wait is bounded at 20 s. Release runs from a scope guard declared after the future, so release happens before the join. `HeldRuntimeAfterSameNameRebirthReadsStaleOrNotFoundNever...` is kept as the same-mount rebirth control.

Mutation walk:
- Remove the in-lock `requireCurrent` or the `origin ==` match in `acquireRefTableRuntime` → the `ColdInstall` case still gets 210, through the slot-epoch check. The test pins the end-to-end property, not each guard. Both guards are independent and sufficient, so this is acceptable.
- Remove both `runtimeStillAttached` calls in `resolveRefOnRuntime` → the `Resident` case returns a value and fails `code == 210`.
- Red log `cas_t04_red_w9cfl9.log`: the resident and cold-miss cases returned 0 and read the catalog twice, as the report says.

## Focus 2: how the six first-run failures went green {#six-failures}

**A product fix for the five duty tests and a fixture change for the wedge test. No assertion was weakened.**

- **Five `CASWriterDuties.*`.** `cas_t04_release_uLvCPx.log` fails at `leaveRejectedCleanupDuty`: `precommitState()` is `NotAttempted`, not `Uncertain`, and `minActive` is 3, not 2. The first version checked only `requireCurrent` on the resident path in `namespaceLifeAdmittedAt`. With the deadline at 100 ms, `requireCurrent` passed (`now < deadline`). The engine then refused before the attempt with a typed refusal, which restored `NotAttempted` and dropped the duty. The final code puts back `refuseUnlessAdmitted(mount_requests.resume(origin))`, which applies the reservation margin, on the resident paths in `namespaceLifeAdmittedAt` ("resident namespace life", "refreshed namespace life"), `acquireReadableRefTableRuntime` and `namespaceStillLogicallyPresent`. These are the refusal points the parent had, with `resume(current->admitted_fence_generation)`. The untyped budget refusal keeps the duty, as the spec requires. The `gtest_cas_writer_duties.cpp` diff only adds `MountAccess::capture(*store)` to six read-back calls, so the request counts, deadlines and duty assertions are unchanged.
- **`ChainEpochBelowTheLiveEpochWritesTheLaneTombstoneBeforeTheRecord`.** It failed with `ref-table runtime: the operation is no longer admitted`. `setLiveWriterEpochForTest(epoch + 1)` under a warm runtime made a fresh capture differ from `rt->origin`. The fixture now closes the pool cleanly and reopens it, asserts `liveWriterEpoch() == epoch + 1`, warms the table with a read and asserts that `{epoch, 3}` is absent. The production path under test is unchanged: the chain ends at `epoch` and the live epoch is `epoch + 1`. All original assertions remain: `writes_before + 2`, no `_ckpt` `GET`, a seal at `{epoch, 3}` with `next_epoch == epoch + 1`, a head at `{epoch + 1, 1}` linking back to it, and no remount scheduled. The absence check on `{epoch, 3}` keeps a recovery tombstone from satisfying these assertions. Without it the change would be vacuous.

Final full run `cas_t04_release_Swz4QJ.log`: `NINJA_EXIT=0`, 5786 passed, `GTEST_EXIT=0`. All six tests and the regression are `OK`. The log header says `HEAD=fc918b89` with a dirty tree. The last `src/` edit is 20:20:41, the focused run ended 20:21:38 and the full run ended 20:24:05, so the run used the committed tree.

## Focus 3: converted tests keep their scenario {#focus-3}

- The wedge test is covered above.
- Three `setLiveWriterEpochForTest` uses remain, all as fixed setup before the first touch or right after a fence rearm with no capture in between: `CASDetachedWork.StopBetweenSnapshotBaseRequestsPreventsThePredecessorGet`, the `bumpFenceGeneration` helper and the `prev_epoch_seal` wire test. None changes an admitted runtime.
- `FailedRemountPublishesNoRuntimeUnderFenceLossGeneration` now captures `old` before the trip. The 210 therefore comes from the ledger's `requireCurrent`, not from a capture on the dead fence, so the test still exercises the ledger.
- In `MutationAdmittedBeforeARemountCannotTakeTheSuccessorRuntime` the lookup now runs before `mutable_admission_after_life_hook`. The old runtime is held across the remount and `requireAttachedRuntime` refuses it with 210. Before the change, the later lookup found the successor and generation equality refused it. The test still checks that the successor's binding survives.
- No test was removed. One test was added. The diff removes 313 and adds 336 assertion lines. Outside `read_contract`, `detached_work` and `wedge_every_attempt`, every hunk is an origin insertion, a `using` or a `ref_pool` local.

## Focus 4: `fc918b89e132` {#focus-4}

- **Passkey: ✅.** `ContentAddressedMetadataStorage::TransactionKey` has a private, user-declared default constructor and `friend class ContentAddressedTransaction`. Under C++20 it is not an aggregate, so `beginAccess({}, op)` outside the transaction does not compile. The `friend class ContentAddressedTransaction` on storage is gone. The only production caller is `ContentAddressedTransaction::writeFile`. The test friend `StorageGateAccess` calls `beginAccessImpl` and `resumeAccessImpl`.
- **M1 test: ✅.** `early->removeRecursive("probe", {})` reaches `checkOpAdmitted(Remove)` → `classifyOperation` → `checkNotReadOnly`. The report's red run (Remove arm removed) failed only this test.
- **Code numbers in comments: ✅.** Each corrected comment was checked against `classifyOperation` (`TransientNotLive` → `throwCasTransientUnavailable`, 210; `IdentityLost` and non-truth `Vanished` → `throwIfLifecycleTerminal`, `INVALID_STATE` 668), `snapshotPoolAccess` (null pool → 668) and `confirmPoolIdentityForEmptyEnumeration` (`KeyAbsent`/`ContainerAbsent` → 668, `AccessDenied`/`Indeterminate` → 210). `PoolLifecycle` has only the two settled `Vanished*` states, so "A `Vanished` disk has nothing to remove" is exact. No "transient … 668" claim is left under `ContentAddressed/`. The `classifyOperation` messages and `checkNotReadOnly("writing")` are fixed. Task 3 P2, P3 and P4 are addressed. P1 is addressed, but its replacement text is imprecise (P2 below).

## Focus 5: unconverted production callers {#focus-5}

✅ `PartFolderAccess.cpp`, `ContentAddressedMetadataStorage.cpp` and `ContentAddressedTransaction.cpp` call only the non-origin `Pool` adapters (`resolveRef`, `resolveRefPinned`, `listRefs`, `hasAnyRefWithPrefix`, `namespaceLife`, `namespaceFilesLifeIfReadable`, `namespaceStillLogicallyPresent`, `dropRef`, `dropNamespace`, `appendRefOps`). Each captures once at its own entry. `CasPartWriteTxn.cpp` and `CasDecommission.cpp` also go through `Pool`. No production code outside `Pool` calls `ref_ledger`. Some outer operations call two adapters in sequence and so capture twice, for example `resolveRef` then `dropRef` in `PartFolderAccess`. Before this task they captured nothing, and Tasks 20–23 own them.

## Sanitizer sweep {#sanitizer-sweep}

No new `LOGICAL_ERROR` expectation. The `EXPECT_THROW(..., DB::Exception)` and `EXPECT_ANY_THROW` hits in touched files are existing lines with an origin inserted. Their throw sites are `CORRUPTED_DATA`, `NETWORK_ERROR` or a test sleep failure. The only new `LOGICAL_ERROR` source is `MountRequests::requireDomain`, and every test origin comes from the pool it is passed to. `gtest_ca_wiring.cpp` adds `expectThrowsCode(READONLY)`, which matches `checkNotReadOnly`.

## Findings {#findings}

### M1 · Minor · CODE: the presence probe can now throw 210 where it used to consult the catalog {#m1}

In `namespaceStillLogicallyPresent` and in `acquireRefTableRuntime` for `RuntimeAdmission::PresenceProbe`, a resident runtime whose catalog life was just invalidated now raises 210 through `requireAttachedRuntime`. `runtimeStillAttached` returns `false` for `catalog_life_invalidated`, and `requireAttachedRuntime` turns that into `throwNotAdmitted`. Three places are affected:
- the fast path's check under `ref_queue_mutex`;
- the fast path's check under `state_mutex`;
- the final `requireAttachedRuntime(origin, *result)` at the end of `acquireRefTableRuntime`.

The parent did not throw there. The fast path tested `!catalog_life_invalidated` and fell through to the cold catalog observation. A resident, recovered runtime returned from the probe's admission went straight to the post-terminal catalog read. The same function explains why: "GC announced the erase of this row during the admission. Throwing would fail `DatabaseOnDisk::dropTable`, which calls `existsDirectory` after its rollback scope; `true` is safe."

The windows are narrow. One is between `invalidateRemovedCatalogLife`'s flag store and its slot reset. The other is GC's second invalidation of the same life after the probe's lock release. The parent already had a related 210 through `identity_conflict`, so this is Minor. It still reintroduces the failure that comment rules out.

Fix: for a current origin, treat "not attached" as "ask the catalog". In the fast path, use `if (!runtimeStillAttached(origin, *current))` to fall through to the cold path. In `acquireRefTableRuntime`, when `kind == PresenceProbe` and the final check fails, return `nullptr` as the `retired_since_observation` arm already does. Superseded and foreign origins still throw, because `runtimeStillAttached` throws for them.

### M2 · Minor · CODE: `resolveRefOnRuntime` emits `RefResolve` "resolved" and can then return absent or throw {#m2}

The new check after `emitEvent(std::move(*pending_event))` can return `std::nullopt` (life invalidated) or raise 210 (origin superseded) after the audit sink has recorded `outcome = "resolved"` for the same lookup. The event log then shows a resolution the caller never received. Either run the final `runtimeStillAttached` before emitting, or drop it. The value was captured under `state_mutex` while attached, and it names an immutable life. Defense in depth is still the check under the lock.

### P1 · Minor · PROSE · IMPRECISE: `acquireMutableRefTableRuntime` "Pin its exact answer" comment {#p1}

The comment reads: "Life resolution may itself have retired a predecessor. Pin its exact answer across the handoff so a later lookup cannot substitute a replacement for a detached runtime."

The lookup does not pin `namespaceLifeAdmittedAt`'s answer, which is a life and not a runtime. A same-life, same-origin runtime installed between the two lookups is still returned, and that is harmless. What refuses a detached runtime is `requireAttachedRuntime`, not when the lookup runs. Suggested wording: "Look up before the hook and validate after it: a runtime detached in between refuses instead of being replaced by a later lookup."

### P2 · Minor · PROSE · IMPRECISE: `Pool::checkFenceOrThrow` header names its callers, not its contract {#p2}

`CasPool.h`: "Fence tests check the transient refusal when the sampled generation is no longer held." This describes who calls the method. It drops what the method throws, and it omits the deadline arm: `CasMountRuntime::checkFenceOrThrow` also throws 210 when `now >= deadline`. Suggested wording: "Throws `NETWORK_ERROR` (210) unless the fence is held at `admitted_generation` and the lease deadline has not passed." The integer form's removal is already placed in Task 50.

### P3 · Minor · PROSE · IMPRECISE (omission): `raw_mount_requests_` is undocumented {#p3}

In the `CasRefLedger` constructor, the comment "The mount plane. Every request this ledger makes is admitted on it" now sits on the `MountRequests &` facade. The second parameter, which the recovery, wedge, epoch-open, chunk, snapshot, birth and scheduler paths still use, has no comment. Add one line saying that it is the same plane, kept for internals that still resume by integer generation.

## Notes, not findings {#notes}

- **Fail-closed widening the report does not mention.** `dropNamespaceImpl` and the reconcile and catalog reads in `namespaceLifeAdmittedAt` now use `MountRequests::resume`, which sets `op.writable`. On an observe-only open, the removal's catalog writes are now refused with `READONLY` before transport. The parent sent them on the raw plane. This is consistent with the spec, and storage's `checkNotReadOnly` usually refuses earlier. The report's "no production protocol … changed" is true for the protocol but not for this refusal point.
- **Error class change.** A resident or held runtime that is superseded or invalidated now usually fails with `throwNotAdmitted` (210, "no longer admitted … or this table's runtime was detached"). The parent's resident read raised the same 210 class with a different message. On the mutable path it raised retry-later (`identity_conflict` / `retired_since_observation`). No caller in this tree branches on the difference. `rethrowRefusedIfSuperseded` keys on the epoch, not the code.
- **`ManualDetachedLedger` callbacks mix live and frozen epochs.** `live_epoch_fn` reads `pool->liveWriterEpoch()`, while `live_epoch_pair_fn` returns the captured `origin.epochs()`. No test in the file remounts, so they agree. A future remounting test there would need both to be live or both frozen.
- **Unpinned by any test (acceptable now).** No test drives `namespaceStillLogicallyPresent`, `namespaceFilesLifeIfReadable` or `hasAnyRefWithPrefix` with a stale origin after a remount. Production cannot reach them with one yet, because the `Pool` adapters capture fresh. The storage tasks (24–25) and the part tasks (20–23) that pass saved origins should add those cases.
- **Redundant guards.** In `acquireRefTableRuntime`, `requireCurrent(origin)` runs twice in one critical section with no work between the calls except the slot lookup and `make_shared`. This is harmless.
