# Review r3: CAS writer admission across self-remount (spec_r3.md)

Reviewer: Opus. Read-only. Code at `cas-pr3011-rework` HEAD `e33792c213b1` (checked). Code is cited by symbol. Spec lines are lines of `spec_r3.md`.

## Verdict: READY WITH FIXES

- No Critical or Important finding.
- All r2 findings (Opus I1, I2, M1–M10; sol's two Important and one Minor) are closed. None of the closing edits adds a safety hole.
- The seven Minor findings are one-sentence spec edits. Three are CODE/TEST: m1 removes a clause, m2 removes a clause, m3 fixes a forced order that cannot run as written. The rest are clarity or PROSE.

## r2 findings: how each was closed

| r2 finding | Closed by | Check |
|---|---|---|
| Opus I1, armed-epoch witness | Line 176 replaces the witness with `duty.origin.writerEpoch() < drainer.origin.writerEpoch()`. | Sound, see "Duty retirement" below. The witness accessor, field and forced order are gone. Line 367 now tests that a defeated rearm cannot mint. |
| Opus I2, removal pre-drain | Lines 184–189: no drain callback. Settlement happens in `Pool` after the ledger returns. | Sound, see "Namespace removal" below. |
| sol Important, claim identity | Step 1 copies `pending.back()` as a per-call claim. An empty queue gives no claim. Forced order at line 369. | Sound. `WriterCleanupQueue::pending` already holds `std::shared_ptr<const WriterCleanupDuty>`, so pointer identity is available without a type change. |
| sol Important, renewal predicate | Lines 132–137: compare renewer and generation directly under `driver_mutex`, separately per plane. | Sound for identity. One clause is too strict (m2). |
| sol Minor, admin tombstone timing | Line 77. | Matches `writeTombstone` (conditional on the owner token via `fenced.replace(key, bytes, current->etag)`) and the `#rejoin-rerun-rule` anchor in `migration.md`. |
| Opus M1 | Line 170. | Closed. |
| Opus M2 | Line 247. | Closed. |
| Opus M3 | Lines 112 and 359. | Closed. |
| Opus M4 | Line 178. | Closed: accepted and stated. |
| Opus M5 | Lines 180 and 184. | Closed. |
| Opus M6 | Line 180 and the A4 row. | Closed. |
| Opus M7 | Line 35. | Closed (see m6 for a remaining nuance). |
| Opus M8 | Lines 48–51. | Closed. Checked `DatabaseOnDisk::renameTable` (`exchange` gives `NOT_IMPLEMENTED`) and `DataPartStorageOnDiskBase` backup (`SUPPORT_IS_DISABLED` on a CAS disk with temporary hard links). |
| Opus M9 | Lines 347–350. | Closed. All named tests exist. |
| Opus M10 | Line 154. | Closed. `CasMountRuntime::allocateBuildSeq` is per-pool monotone. |

## What I checked and found correct

### Duty retirement (line 176)

- **Minting.** An origin is minted only after `checkFenceOrThrow` for the sampled generation. A trip increments the generation (`tripFenceState`), so a lost latch always means a moved generation.
- **Epoch publication order.** `setLiveWriterEpoch` release-stores the epoch after the step-zero trip in `tryRemountOnce`. `liveEpochPair` acquire-loads it, then `readFence` acquire-loads the word.
  - A capture that sees epoch E+1 therefore sees the trip and refuses an old generation.
  - So no mixed pair (old generation, new epoch) can be minted.
- **Arms.**
  - Production arms only in `Pool::open` (unconditional, once) and in `tryRemountOnce` (conditional).
  - The remount epoch comes from `allocateWriterEpoch`'s durable counter.
  - A failed conditional arm leaves the fence lost, so nothing can be minted at the defeated epoch.
  - Within one domain, a lower duty epoch than a current drainer's epoch therefore implies a successful rearm after the duty's origin.
- **GC safety.** Local retirement only advances `minActive`. `buildPrefixEligibleUnderFloor` already passes any prefix whose epoch is below the floor's epoch, so retirement changes no GC eligibility for the old build.
- **Late landing.** A still-flying old precommit append either wins its slot (successor recovery replays it, and the binding protects the manifest until the stale-precommit sweep) or loses it to the seal.
- **Domain.** The queue is per `Pool`. The storage publishes `cas_store` once in `startup` and never swaps it, so every queued duty shares the drainer's domain.

### Namespace removal (lines 184–189)

**Settlement outcomes.** I enumerated every normal return of `CasRefLedger::dropNamespaceImpl`. Each is one of step 3's settle outcomes:

| Return | Settle outcome |
|---|---|
| `already_absent` at the initial read | absence of the name |
| `Cancelled` | exact creator cancellation |
| `EntryChanged` then no row | absence of the name |
| `LifeRemoved` from `ensureRefTableRecovered` | terminal record of the initial life |
| Already-terminal runtime | terminal record of the initial life |
| Raced empty `build_ops`, then the final `return stats` | terminal record |

Every other outcome throws, including a life mismatch, which gives 210. So "settle after a normal return" is exact (see m4 for the wording).

**Claimed duties.**
- Claimed duties were enqueued before the claim. A destructor queues a duty only after its precommit append was attempted.
- That append needs a `Live` life, so a claimed duty's life is the read's life or an ended predecessor.
- The terminal transaction in `dropNamespaceImpl` removes every `getPrecommits()` binding regardless of epoch. The lane resolves a wedge before that append.

**No deadlock.**
- The holder of `draining` enters the ledger without `writer_cleanup_mutex`.
- While it waits on another remover's `removal_attempt_active`, that remover holds no claim: only one caller holds `draining` per namespace.
- Lane items were admitted before the claim, and closures are pure on state.
- The snapshot publisher reaches the ledger directly.
- `CasMountRuntime::cancelInflightBuildsForNamespace` only stores an atomic. A build destructor that runs on the remover thread only takes `writer_cleanup_mutex` briefly in `enqueueWriterCleanupDuty`.

**Existing test.** `CASWriterDuties.DropNamespaceOverloadsServicePendingDutyBeforeRemoval` (asserts `minActive == peekNextBuildSeq`) still holds under the new settlement.

### Renewal planes (lines 132–137)

- **Identity.** `DriverLease::finish` runs under `driver_mutex`. `installRenewer` requires a dormant or parked driver, so `call.renewer == mount_renewer.get()` excludes a predecessor renewer's late reply. `renewalLive` takes `driver_mutex`, so the "no `op.admitted` under the mutex" rule is necessary.
- **Lease-plane redo.** It installs while the latch is set. The subsequent conditional arm's `writeArmedLease` overwrites the deadline anyway.
- **Startup redo.** It is admitted at generation 0 with the unarmed `UINT64_MAX` deadline, so the writer-plane check passes.

### Zombie table, user table, docs, mapping

- **Zombie table.** No change since r2 except line 77. I found no request kind where a same-process late send is worse than a zombie's and the spec misses it.
- **User table.** Spot-checked citations: `checkMutationStatus` (341), the `CaRelinkPromote::Unresolved` arm (234), the `DatabaseCatalog` drop job.
- **Docs.** All five doc pages exist.
- **Model configs.** The named `CaDiskLifecycle` configs (`main`, `fence_cond`, `witness_refusedrearm`, `sab_uncondrearm`, `sab_cond_notrip2`) exist.
- **Mapping.** A1–A5, the rearm spec, C1, round 4–6 findings and all 9 backlog items map to closing rules.

## Critical

None.

## Important

None.

## Minor

### m1. Step 4's remover revalidation adds nothing, and its failure leaves settled duties pinned. CODE/TEST (simplicity, liveness).

**Spec:** line 189, "On success, under `writer_cleanup_mutex` revalidate the remover and pop …".

**Why the revalidation adds nothing:**
- Step 1 already revalidates before taking the claim, under the same lock.
- So the claimed prefix holds only duties of the remover's epoch or older. A successor duty would need a remount before step 1, and step 1 would then refuse.
- The durable terminal record, proven absence, or exact cancellation settles those duties no matter what the remover's currency is afterwards.

**Failing scenario:**
1. The terminal append succeeds.
2. The deadline lapses, or a remount completes, before step 4. `requireCurrent` fails, and the duties are retained.
3. The namespace is a dropped table's UUID and is never mutated again.
4. The duties pin `minActive` until restart or remount, which blocks current-epoch orphan sweeps of later builds.
5. They also withhold the clean farewell (`~Pool` computes `drained` from `!writerCleanupDutiesPending()`).

The spec also does not say what the caller sees in that case: success, or 210 and a retry. The window is narrow because the append's gate reserved budget plus margin, but the clause has no benefit.

**Smallest change:** in step 4, replace "revalidate the remover and" with nothing. Add: "The claim was validated in step 1. A durable settle outcome settles it regardless of later remounts."

### m2. The writer-plane install's "unexpired deadline" clause is stricter than the guarantee and turns a late commit into a trip. CODE/TEST.

**Spec:** line 134.

**Code:**
- Writer-plane renewals are sent only through the mount gate (`CasMountRuntime::admit` refuses `NoBudget` past the deadline). So the clause bites only when a committed reply arrives after the deadline.
- In production that is the decommission admin pool, which sets `bounded_background_renewal = true` in its `MountConfig`.
- The rejected install leaves the deadline expired. The next bounded renewal cannot send, ends `Terminal`, and `DriverLease::finish` trips the fence: the admin drain aborts.
- Today `publishRenewedDeadline` installs `attempt_start + TTL`. That is safe because the conditional replace committed under the same slot token.
- Line 170 itself says deadline expiry leaves the incarnation current. Generation equality already excludes a successor, and "clear latch" is implied by it (a trip moves the generation).

**Smallest change:** "require `call.admitted_generation == fenceGenerationOf(fence.state)` and a clear latch in one `readFence` snapshot". Drop the deadline term.

### m3. The forced order "renewal in the same generation after expiry" cannot run as written on the writer plane. TEST (clarity).

**Spec:** line 366, "Expire the deadline without a trip. Abandon one private build now and another after renewal in the same generation."

**Code:**
- Fixtures without `background_watermark` renew through `renewWatermarkOnce`. That is a `DirectCall` on the writer plane (`MountLeaseRenewer::renew` on `mount_requests`).
- Past the deadline the gate refuses `NoBudget`, the result is `Terminal`, and `DriverLease::finish` calls `tripMountLost` for `DirectCall`. The generation moves, so the second abandon would report `superseded`.
- Only the unbounded background worker (`renewUntilDefinitive` on `open_requests`) renews an expired deadline without a trip.

**Smallest change:** name the lease-plane worker ("after a background `renewUntilDefinitive` renewal").

### m4. State that settlement equals a normal ledger return. CODE/TEST (clarity, future-proofing).

**Spec:** lines 184 and 188.

**The gap:** `DropNamespaceStats` carries only `committed_refs`, `precommits` and `already_absent`, so `Pool` cannot tell `Cancelled`, `LifeRemoved` and success apart. It does not need to: every normal return is a settle outcome (enumerated above). An implementer may still add an outcome enum. A future normal return that is not a settle outcome would silently retire duties.

**Smallest change:** in step 3, add "`dropNamespaceImpl` returns normally only on these outcomes and throws on every other. Keep that contract: a new normal return must be one of them."

### m5. "Otherwise retain it and refuse" covers only impossible states. CODE/TEST (clarity).

**Spec:** line 176.

**The gap:**
- A queued duty with a foreign domain cannot exist, because the queue is per `Pool`.
- A different origin with an equal epoch cannot exist either, because each arm has a distinct epoch.
- Line 112 makes a foreign domain `LOGICAL_ERROR` everywhere else. Here a 210 refusal would repeat forever on a state that signals a bug.

**Smallest change:** "A foreign-domain duty raises `LOGICAL_ERROR`. An equal or higher epoch with a different origin is unreachable and raises `LOGICAL_ERROR`."

### m6. Test hooks violate the retirement premise. TEST.

**Spec:** line 176 ("every arm after startup remounts at a strictly greater epoch") and line 108 ("Use a fixture friend").

**Code:**
- `Pool::setLiveWriterEpochForTest` changes the epoch without a trip or arm.
- The public unconditional `Pool::armMountFence` arms without a remount.
- These hooks appear 47 times in `src/Disks/tests/`, for example in `gtest_cas_ref_wedge_every_attempt.cpp` and `gtest_cas_detached_work.cpp`.
- A fixture can therefore hold two same-generation origins with different epochs. The retirement rule would then retire a live same-incarnation duty locally.

**Smallest change:** "Tests of duty retirement reach a higher epoch only through `tryRemountOnce`. Fixtures that set the epoch directly must not mint origins across that change."

### m7. Prose. PROSE.

- **Line 176 cites `P:1714` as the proof of strict epoch growth. IMPRECISE.** That line is a `chassert`, debug-only. The proof in release is `allocateWriterEpoch`'s durable monotone counter. Cite that instead.
- **Line 35, "Hold no new mutex across I/O". IMPRECISE.** The removal now holds the per-namespace `draining` claim across its entire ledger call: another remover's `removal_attempt_active`, lane drain, terminal append and `publish_settle_cv`. Every ordinary mutation of that namespace waits on it. That is correct and bounded by the removal's own retries, but it is a lock-like hold across I/O. Add "The removal's queue claim blocks that namespace's mutations for the removal's duration".
- **Line 118, "refuse any live replacement". IMPRECISE.** `ContentAddressedMetadataStorage::startup` publishes `cas_store` once and `shutdown` only nulls it, so a live replacement cannot occur within one storage. Say what this guards (a binding that was empty because the pool had `Vanished`), or drop it.

## Answers by question

| # | Answer |
|---|---|
| 1 | No missing write path. No path regains fresh authority. Duty retirement and removal settlement are local bookkeeping backed by a durable fact. |
| 2 | Each row's protection is real, line 77 included. No unhandled same-process-worse request kind. |
| 3 | The epoch rule is sound (see "Duty retirement" above). Per-call removal claim: no deadlock, no lost or stolen claim, exact settlement (m1, m4). Renewal: identity checks correct, the deadline term is too strict (m2). |
| 4 | Accurate, including the four new rows. All five doc pages exist. |
| 5 | Every goal and finding maps to a closing rule. All 9 backlog items are disposed. |
| 6 | Clauses not needed for the guarantee: the remover revalidation (m1) and the install deadline term (m2). Places an implementer would guess: m3, m4, m5. |
