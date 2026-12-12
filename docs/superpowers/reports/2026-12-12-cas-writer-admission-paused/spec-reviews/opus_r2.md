# Review r2: CAS writer admission across self-remount (spec_r2.md)

Reviewer: Opus. Read-only. Code at `cas-pr3011-rework` HEAD `e33792c213b1`. Code is cited by symbol. Spec lines are lines of `spec_r2.md`.

## Verdict: READY WITH FIXES

No Critical findings. I found no write path that escapes the inventory, and the zombie table holds against the code. Both Important findings are simplifications. Each removes a mechanism the guarantee does not need, and each has a small cost of its own: a refusal window in I1, a reentrant cross-layer callback in I2. The Minor findings are places where an implementer would have to guess, plus prose that states a design instruction as if it were a fact about the code.

## What I checked and found correct

- **Inventory (question 1).** I listed every file with `create`, `replace`, `readModifyWrite*`, `submit`, `publish`, `remove*` or a direct `IObjectStorage` write, and every caller of the writer APIs outside the CAS directory: `InterpreterSystemQuery`, `DataPartsExchange`, `CasGcScheduler`, `StorageSystemContentAddressedMounts`. Each one maps to a row from 1 to 66. Every `mountRequests().admit()` and `mount_requests.admit()` site maps to a row: `T` `fanOutBlobUploads`, `CasDecommission` (2 sites), `PartWriteTxn` constructor, `requireAdoptable`, `ensureBlobPresent`, `cleanupStagedManifestDebrisBestEffort`, `sweepNamespace`, `Pool::listNamespaces`, `listMirroredChildren`, and `dropNamespaceImpl`'s initial read. Every remaining `live_epoch_fn()` sample is listed or only explains a refusal (`rethrowRefusedIfSuperseded`). The inventory partitions (47 + 19 = 66).
- **Zombie table (question 2).**
  - Each cited mechanism is in the code: the recovery tombstone in `runRecoveryWalkOnce` (seals chains at or below `last_unclean_epoch`, adopts stragglers), `createNamespaceStep1` (`resend_unresolved = false`, fresh incarnation per decision), `createCkptAtCreation`, manifest create with no `HEAD` (`stageManifest`), and the `CasPlainObjects` single-request token conditions.
  - Each cited model and config exists, including `CaBlobIntentProtocol_safe_p1_late_intent_delete.cfg`. `ClockLies = FALSE` is set in the `safe_lateland*` configs.
  - I found no request kind where a late send from the same process is worse than one from a zombie and the spec misses it. The same-process-only hazards are covered:
    - a late reply installs into the successor (the install check in `commitRefChunk` and `DriverLease::finish`);
    - a late hot-key cache fill (`CasHotKeys` is a hint, and a verdict decided on it is reread);
    - successor builds cancelled by an old removal (the origin filter on `cancelInflightBuildsForNamespace`);
    - an old renewer's deadline (`AdmittedRenewerCall::admitted_generation`).
- **Rearm (question 3).**
  - `armMountFence(FenceTrip, ...)` is a single `compare_exchange_strong` from the step-zero word, and `readFence` reads the deadline, the clock, then the word.
  - Remount always allocates a strictly greater epoch (`allocateWriterEpoch`, asserted in `tryRemountOnce`).
  - The worker retries with the 1–30 s backoff (`remountLoop`).
- **Removal path (question 3).** Claiming a queue prefix before the first catalog read is the right bound, and it settles R2-3. The terminal transaction built in `dropNamespaceImpl` removes every precommit of the life regardless of epoch. Lock order holds: `writer_cleanup_mutex` is released before any ledger call, and no thread waiting for the claim holds a lane item that the removal waits on. The snapshot publisher reaches the ledger directly (`dispatchSnapshotPublisher`), not through the `Pool` wrapper, so the wait for `pending_snapshot_publishes` cannot meet the claim.
- **Duty retirement safety.** Retiring an old duty locally is safe. Either the old precommit binding still protects its manifest (`activeManifestKeys`) until the successor's stale-precommit sweep removes it, or the successor's recovery seal means it never lands. `buildPrefixEligibleUnderFloor` already makes old-epoch prefixes eligible regardless of `min_active`.
- **User-visible table (question 4).** These citations match the code: `checkMutationStatus` (341), the `CaRelinkPromote::Unresolved` arm (234), the `DatabaseCatalog` drop job and `waitTableFinallyDropped`, and `throwCasWriteRetryLater` and `throwCasTransientUnavailable` (210). All five doc pages exist.
- **Mapping (question 5).**
  - Every row of the CONTEXT findings table maps to a rule that closes it: C1, round 4 I1 and M1, round 5 I1–I5, the `renameCommittedRef` rename gap, and the round 6 `admitStagedTransfer` composition.
  - The rows for the A1–A5 goals and the rearm spec also map.
  - All 9 backlog items appear with a disposition.
- **S11 / CAS-624 is not regressed.** The soak run stayed in epoch 1 (`2026-12-09-cas-s11-orphan-manifest-after-refused-precommit.md`), so it takes the current-incarnation arm, which keeps immediate cleanup.
- **The r1 findings are resolved by r2.** I1–I3 were dropped by owner decision 2. I4's collector is removed. I5's user table was added. M4 and M5.4–M5.7 are addressed.

## Critical

None.

## Important

### I1. `last_armed_writer_epoch` is redundant; the drainer's own origin already proves succession. CODE/TEST (design simplicity).

- **Spec:** line 98 (accessor), line 126 (field, store order, "a racing reader can only delay retirement"), line 165 (retirement rule), line 173 ("apply the armed-epoch rule"), line 348 (forced order).
- **Argument from the code:**
  - An origin is minted only at an armed generation. `finishCapture` calls `checkFenceOrThrow(generation)`, which refuses a lost latch or a moved generation (`CasMountRuntime::checkFenceOrThrow`).
  - Startup arms before the pool is shared (line 122). Production has one unconditional arm, in `Pool::open` through `Pool::armMountFence`. Every later arm is `tryRemountOnce`'s conditional arm, with an epoch from the durable monotone counter (`allocateWriterEpoch`; `chassert(writer_epoch > mount_runtime.liveWriterEpoch())`).
  - So a validated current drainer and a same-domain duty with `duty.origin.writerEpoch() < drainer.writerEpoch()` already imply a successful remount after the duty's origin. The queue is per `Pool`, so the domain always matches.
  - The witness adds no information. Its only effect is the window between a successful `compare_exchange_strong` and the release store. A successor that mints there and mutates a namespace with an old duty gets 210 ("retain it and refuse") on its first `INSERT` after the remount.
- **Cost of keeping it:** a new atomic, an accessor, a publication-order argument, a forced-order row, and a spurious 210 window.
- **Smallest change:**
  - Line 165: "A validated drainer retires a same-domain duty locally when the duty's `writerEpoch()` is below the drainer's own. It issues no request for it."
  - Delete line 98's row, the second paragraph of line 126, and the "armed epoch" clause of line 173.
  - Line 348: a failed rearm leaves no current origin, so nothing can drain.

### I2. The removal's pre-drain of the claimed prefix is unnecessary; settling after the terminal removal already covers it. CODE/TEST (design simplicity, lock surface).

- **Spec:** line 172 ("For an open lane drain the claimed prefix outside ledger locks before closing admission. Inject `drain_claimed` … `drainClaimedWriterCleanupDuties` … Decrement the saved length per pop").
- **Evidence:**
  - The terminal transaction's `build_ops` in `CasRefLedger::dropNamespaceImpl` emits an exact `OwnerTransition` removal for every precommit in `state.getPrecommits()` regardless of epoch, followed by `RemoveNamespace`. The lane resolves any wedge before that append.
  - Line 173 already settles the claimed prefix on terminal removal of the initial life, on verified absence, or on exact creator cancellation.
  - So every duty the pre-drain would discharge is discharged by the removal itself. If the removal fails, line 174 keeps the duties, and the next ordinary mutation drains them.
- **Cost of keeping it:**
  - A ledger → `Pool` → ledger reentrant callback issued inside `dropNamespaceImpl` while `removal_attempt_active` is set.
  - A second drain entry point that must not "claim again".
  - Saved-length bookkeeping per pop.
  - Two more forced orders.
- **Smallest change:** replace step 1's drain sentences with: "The removal does not drain. It holds the claimed prefix through the removal and settles it only on the three outcomes of step 2. On any other exit it releases the claim with the prefix intact." Drop `drain_claimed` and `drainClaimedWriterCleanupDuties`.

## Minor

### M1. "Superseded" is not defined for the abandon arms. CODE/TEST (clarity).

- **Spec:** lines 161–162 and the A4 mapping row.
- **The gap:**
  - `requireCurrent` (line 107) also fails on a lapsed deadline.
  - If "superseded" means "not `requireCurrent`", a paused lease with an unchanged generation is reported as `build_abort` `superseded`, and its cleanup is skipped. That is the S11 / CAS-624 case, which stayed in epoch 1.
- **Change:** say that "superseded" means the origin's domain or generation is no longer current. A lapsed deadline is the current incarnation: it takes the current arm, and its cleanup is refused or succeeds by the ordinary gate.

### M2. The drain behaviour of `Pool::appendRefOpsIfBorn` is unspecified. CODE/TEST (clarity).

- **Spec:** line 190 adds it to `Pool`. Line 146 uses it in `dropRefExact`, and line 163 uses it in abandon's exact removal. Line 232 says "Keep … internal".
- **The gap:**
  - It does not exist on `Pool` today. The drainer calls `CasRefLedger::appendRefOpsIfBorn` directly.
  - Every other `Pool` mutation goes through `mutateRefsAfterWriterCleanup`.
- **Change:** say whether it drains queued duties first, and replace "Keep" with "Add".

### M3. The error class for origin misuse is unstated. CODE/TEST (clarity, test shape).

- **The gap:** the spec does not say which exception a foreign-domain origin, or an origin of a replaced pool, gets. This covers `belongsTo` failing in `resumeAccess`, `requireCurrent` and `resume`.
- **Consequence:** if it is `LOGICAL_ERROR`, the forced order "Try equal counters in different pools" (line 341) must be a death test.
- **Change:** name the class: `LOGICAL_ERROR` for a foreign domain, 210 for a stale generation.

### M4. Teardown and floor accounting of retireable old duties are unstated. CODE/TEST (clarity, pre-existing liveness).

- **Evidence:** `~Pool` and `forgetDisk` compute `drained` with `!writerCleanupDutiesPending()`. Old duties are retired only when their own namespace is mutated again.
- **Consequences:**
  - After a remount, an idle namespace keeps an old duty. That withholds the clean farewell, so the next start waits out the lease.
  - The duty also pins `min_active`, so this server's current-epoch orphan prefixes stay ineligible.
  - This is pre-existing. r2 makes these duties retireable without I/O.
- **Change:** state the decision. Either accept the behaviour as is, or let teardown (or the successful remount) retire duties from older epochs before computing `drained`.

### M5. Prose states design instructions as facts. PROSE, IMPRECISE.

- **Line 170:** "Both `Pool::dropNamespace` wrappers bypass `mutateRefsAfterWriterCleanup`." Both overloads call it today. Write "Make both wrappers bypass …".
- **Line 166:** restates existing orphan-sweep rules as requirements without saying they exist: `manifestDeletionPremise` rule 1, the coverage and hold arms, and `excludeCandidatesWithChangedCatalogEntries` ("Recheck the catalog after floor reads"). Mark them "unchanged".

### M6. "Bodies left for the orphan sweep" hides the reclaim condition. PROSE, IMPRECISE.

- **Spec:** line 162, line 332 ("can reclaim it once eligible"), the A4 mapping row.
- **The condition:** for a catalogued namespace, rule 1 of `manifestDeletionPremise` retains the body until a record of a later epoch in that same namespace is folded. The successor's recovery tombstone keeps the old epoch's id. An idle namespace keeps the body indefinitely.
- **Change:** state that condition.

### M7. "No new … locks" (line 35). PROSE, IMPRECISE.

- **The gap:** the per-transaction `std::once_flag` blocks concurrent openers during capture, as line 114 itself says.
- **Change:** say "no new mutex held across I/O".

### M8. The user-visible table does not cover all user operations. PROSE, IMPRECISE.

- **The gap:** it has no row for `RENAME TABLE` or `EXCHANGE` on an `Ordinary` database (`moveDirectory`), for `FREEZE` or `BACKUP` into shadow namespaces (`createHardLink`, backup-prefix `removeRecursive`), or for `TRUNCATE`.
- **Change:** add rows, or say "other DDL behaves as Foreground `ALTER`".

### M9. Line 333 cites test line numbers. PROSE.

Name the tests instead: `CASRefWriterRemount.RefusedStalledPrecommitFailsAloneInItsBatch` (line 7760) and `CASRefWriterRemount.CleanupDutyOfAnUnbornNamespaceBirthsNothing` (line 8050).

### M10. `BlobUploadResult` carries both `origin` and `build_seq`. CODE/TEST (simplicity, small).

- **Spec:** line 145.
- **The redundancy:** `build_seq` is unique within a pool, so an equal `build_seq` already implies an equal origin.
- **Change:** keep one field, unless a compile-time authority argument is the point. If it is, say so.

## Answers by question

| # | Answer |
|---|---|
| 1 | No missing write path. No path obtains fresh authority under the stated rules. |
| 2 | Every row's protection is real. No unhandled same-process-worse request kind. |
| 3 | No deadlock or unbounded wait found. The witness (I1) and the removal pre-drain (I2) can go. Superseded definition (M1), teardown accounting (M4). |
| 4 | Accurate citations. Rows missing for rename, freeze/backup and truncate (M8). |
| 5 | Every goal and finding maps to a closing rule. A4's superseded case is redefined by owner decision 3 (M6 wording). |
| 6 | I1, I2 and M10 are not needed for the guarantee. The guesses are M1–M4. |
