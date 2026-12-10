# Rework of PR 3011: a writer fix PR and a sweep PR

Status: draft 5, 2026-12-10. Code base: https://github.com/Altinity/ClickHouse/pull/3011 at `6b746bd9b38f`
(worktree `pr-3011`). Paths are under `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/` unless they
start with `src/`, `docs/` or `utils/`. `Txn.cpp` = `Pool/CasPartWriteTxn.cpp`, `Ledger.cpp` =
`Pool/CasRefLedger.cpp`, `Sweep.cpp` = `Gc/CasOrphanManifestSweep.cpp`, `Gc.cpp` = `Gc/CasGc.cpp`,
`writer tests` = `src/Disks/tests/gtest_cas_ref_writer.cpp`. Line numbers are of `6b746bd9b38f`.

Review inputs, all in `tmp/review_3011/` of the `master` worktree: 13 reviewer reports (`01_*.md` ... `17_*.md`),
4 precedent lookups (`c1_*.md` ... `c4_*.md`), `codex_astra.out`, 4 backlog studies (`b1_*.md` ... `b4_*.md`),
and the reviews of drafts 1 and 2 of this spec (`spec_review_r1.md`, `spec_review_r2.md`,
`spec_review_r3.md`, `spec_review_r4.md`, `spec_builder_check.md`).

## Decision {#decision}

PR 3011 is split into two pull requests, each based on `antalya-26.8`:

- **PR A, writer, category Bug Fix.** A build that a self-remount superseded cannot grant its manifest, cannot
  start the birth of a namespace, and deletes the manifest body it staged. Five commits. Closes CAS-624 and
  CAS-548. Leaves CAS-391 open for its `cas-fsck` criterion, CAS-379 for its life-binding criterion, CAS-350 for
  its reacquire-path criterion.
- **PR B, sweep, category Performance Improvement.** The orphan sweep skips the namespace's protection view
  when the deletion premise refuses the key for missing coverage or by rule 1. A held namespace keeps the old
  path and its counter.

PR 3011 is closed with links to both. Neither PR changes an on-store format or adds a setting.

Changed against draft 1, with the reason:
- **CAS-196 is out of PR A.** The task's criterion 2 needs a "slot used" state apart from "removal owed". The
  original build made the precommit binding and consumed it in `promote`; a fresh build that re-adds the
  committed manifest makes no new binding, yet becomes `Durable` (`Txn.cpp:877-879`, `:916`) and records a
  removal duty for a binding it never made. That is a design of its own. The save and restore of the earlier
  intent (commit `f2a0adff117e`; its test `ARefusedSecondPrecommitKeepsTheDurableDuty` came with
  `ec2a7ea77272`, both 2026-11-27) stays as is.
- **The `cancelled` check in the closures is out of PR A.** It needs `PartWriteTxn::cancelled` to become shared,
  which makes the class copyable, and it does not close CAS-379.
- **B1 skips the view for a missing coverage row too.** The measured saving of PR 3011 is in the first round
  after a load with GC stopped. By the code that round has no adopted coverage for the new namespaces, so the
  refusal is for missing coverage, not rule 1. This is an inference: the published counter does not separate
  the two. The measurement of B3 settles it.

## Why {#why}

The review of PR 3011 found no path to a deleted body under a live reference. It found:

- A safety fix shipped under "Performance Improvement" together with an unrelated speed-up. A revert of one
  takes the other. The two commits share no code (`03_ockham.md`).
- The writer fix closes the grant but leaves neighbours open in the same functions: the staged body is not
  deleted, a namespace can be born for a build that is then refused, and the invariant is checked in one
  caller only (`13_lifetime.md`, `codex_astra.out`, `17_premise_audit.md`).
- The sweep change moves hold refusals into a counter that the operator's log line ignores
  (`01_ux_contract.md`, `08_operability.md`, `06_docs.md`, `07_code_quality.md`, `02_architecture.md`,
  `17_premise_audit.md`).
- Tests lost their positive class counts and do not cover a namespace whose live parts are of an older epoch
  than the fold cursor (`11_tests.md`).
- The changelog states the best case as the general one (`06_docs.md`, `17_premise_audit.md`).

Backlog tasks CAS-391, CAS-379, CAS-624, CAS-548 and CAS-350 describe the same writer code.

## Goals, non-goals, anti-goals {#goals}

Goals:
- Every finding of the review graded major or minor has a named change or a named reason to leave it
  (see [Dispositions](#dispositions)).
- Each commit of PR A is one story with its own test and can be reviewed alone.
- A sweep key is deleted only after the same checks with the same evidence as before PR 3011. No writer change
  refuses a build of the live epoch that is accepted today.

Non-goals (each stays a backlog task):
- CAS-196: one `precommitAdd` per build.
- CAS-391, `cas-fsck` check for existing cross-epoch grants.
- CAS-379 criterion 2 and CAS-42: a build records the namespace life it was admitted under.
- CAS-515, CAS-545, CAS-546, CAS-544, CAS-52, CAS-311, CAS-446.
- CAS-626, CAS-358 stage 2, CAS-533.

Anti-goals:
- A new setting, a new on-store field, a new lock.
- A fallback that deletes or grants when a check cannot be made. Every new refusal is a retain or a
  retry-later.
- New backlog tasks. Leftovers are recorded in the existing tasks named here.

## Facts the design rests on {#facts}

Read in the code at `6b746bd9b38f`; draft 1's list was checked by `spec_review_r1.md` and corrected.

1. **Remount order** (`Pool/CasPool.cpp:1728-1790`): the mount fence is lost; `setLiveWriterEpoch` publishes the
   new epoch (`:1736`) while the fence is still lost; recoveries are cancelled; `quiesceRefTablesForRemount`
   marks every cached runtime `superseded_by_remount` and clears the name slots (`Ledger.cpp:2250-2259`); the
   fence is re-armed.
2. **A closure fails alone.** `build_ops` runs at most once per item inside the flush (`Ledger.cpp:3873`); its
   exception goes to `complete_error({it}, ...)` (`:3903-3906`). The waiter rethrows with the dynamic type kept
   (`Pool/CasRefLedger.h:46-52`). An earlier chunk's failure can complete an item whose closure never ran
   (`Ledger.cpp:3928-3932`).
3. **The only grant is `AddPrecommit`**, and the only production producer is `PartWriteTxn::precommitAdd`
   (`Txn.cpp:877-899`). A fresh grant must name an id staged by that build, which carries the build's epoch.
   Test helpers also produce it with a fixed epoch: `publishCommittedOps` callers in
   `src/Disks/tests/gtest_cas_ref_ckpt.cpp:77-85` and `gtest_cas_ref_contiguous_alloc.cpp:240-249` use
   `ManifestRef{1, ordinal, 1}`, some on a successor mount.
4. **Catalog birth precedes the closure.** `appendRefOps` (`Ledger.cpp:2436`) calls
   `acquireMutableRefTableRuntime` (`:1041`), which calls `namespaceLife` (`:5674`). With no resident runtime,
   `namespaceLife` captures the fence generation (`:5772`), reads the catalog, and for a name with no `Live`
   row calls `resolveNamespaceLife` (`:5785`), which durably creates the `Live` row and `_ckpt`. The ref-log
   `NamespaceBirth` op is built later, in the closure. An empty `Live` row leaves only through `dropNamespace`
   and the reconciler.
5. **`abandon` has a cancelled arm** (`Txn.cpp:1193-1228`): no append; `alive = false`; state `Settled`; retire
   the build sequence; `cleanupStagedManifestDebrisBestEffort`. It precedes `requireAlive` (`:1229`), where a
   superseded build throws before any cleanup.
6. **`cleanupStagedManifestDebrisBestEffort`** (`Txn.cpp:1331-1356`): `HEAD`, then a remove conditional on that
   etag, per staged body; failures are swallowed; the precommit manifest is skipped when
   `precommit_state != NotAttempted`. The fence check happens in the requests themselves.
7. **The give-up arm with nothing sent** (`Ledger.cpp:4704-4732`) resets a matching `Writing` attempt to
   `Ready`, counts `CASRefAppendPreAttemptRefused` and completes the chunk with a plain retry-later. All
   survivors of a chunk share one encoded object and one logical create, so its `sent_any`
   (`Backend/CasRequests.cpp:1361`) holds for each of them. `precommitAdd` restores its intent only on
   `RefAdmissionRefusedException` (`Txn.cpp:904`), so the state stays `Uncertain` and fact 6 keeps the body.
8. **The stale-precommit sweep** (`Ledger.cpp:5515-5590`) selects a chunk from `rt->state`, appends through
   `appendRefOps(ns, ...)`, which resolves the runtime by name again, then measures progress on `rt->state`.
   It returns when `rt->state` has no stale binding; an exception from the append also ends it. When `rt` is
   superseded the append goes to the successor: its closure removes the binding there if the successor still
   holds it and returns no ops otherwise. `rt->state` does not change either way, so the loop repeats.
9. **Production calls `precommitAdd` once per build** (`ContentAddressedTransaction.cpp:468`,
   `Parts/PartFolderAccess.cpp:524`). Tests call it twice.
10. **Sweep page order** (`Sweep.cpp:806-970`) for a catalogued namespace with no view on this page yet: floor
    check; then, new in PR 3011, the premise on a coverage-only view (`:822`); then the namespace budget and
    the view (`activeManifestKeys`, which may resample coverage); then the skip of keys in the active set,
    which holds current owners and tail-removal targets; then the full premise. The premise refuses in this
    order: no coverage, hold, clamped, absent, rule 1 (`UnconsumedSeal`), rule 2 (`TailRemoval`)
    (`Sweep.cpp:466-533`). Rule 1 needs the cursor's epoch to be strictly above the manifest's.
11. **The retention log line** (`Gc.cpp:4828-4860`) and `topRetainReason` (`Sweep.cpp:435-450`) rank five
    classes. With all five at zero the line is not written.
12. **`writer_epoch` is allocated on every writable mount.** After a restart a namespace's chain moves to the
    next epoch at recovery or at its first append. Manifests written before the restart pass rule 1 once the
    adopted cursor of that namespace is in a later epoch.

## Approaches {#approaches}

### Shape of the delivery {#approach-shape}

| Option | Trade-off |
|---|---|
| Keep one PR, fix findings in place | One CI run. A revert of the speed-up reverts the safety fix; the changelog category fits one half. |
| **Two PRs from `antalya-26.8`** (chosen) | Two CI runs. Each can be reverted, backported and judged alone. The writer commit touches no file PR 3000 touches; the sweep commit overlaps PR 3000 in 5 lines of one test. |
| Writer PR now, sweep folded into CAS-533 later | Loses a measured speed-up that is 20 lines of code. |

### Sweep: which refusals skip the view {#approach-sweep}

| Option | Trade-off |
|---|---|
| A. Every pre-view refusal skips the view; one counter (PR 3011) | A held namespace leaves the log line. Rejected by six reviewers. |
| B. Only rule 1 skips the view | Keeps every class counter as before. Loses the measured saving: the bench's condemning round is refused for missing coverage. |
| **C. A missing coverage row and rule 1 skip the view; hold, clamped and absent take the old path** (chosen) | Keeps the saving in both rounds. The existing `retained_*` increment sites and their ranking stay unchanged. The two shortcuts get their own `skipped_*` counters, which include live parts and do not drive the log line. Cost: a namespace that stays without a coverage row is seen in a metric, no longer in the log line. |
| C2. As C, but a missing coverage row counts in `retained_no_coverage` | Keeps that log signal. A healthy pool with a fresh table then writes the retention line whenever that count changes, and `no_coverage` outranks `hold` by count, so the line, which prints the top reason only, hides a hold. Rejected. |

### Writer: where the epoch check lives {#approach-writer}

| Option | Trade-off |
|---|---|
| Closure only (PR 3011) | Safe today. A second producer of `AddPrecommit` would have to remember the check. A namespace can be born by a stale build. |
| **Closure, plus a ledger assertion, plus a check before catalog birth** (chosen) | The closure gives the typed retry-later and is the contract of CAS-391. The ledger assertion guards the one-sided GC invariant against a future producer. The pre-birth check stops a stale build from starting a birth. |
| Move the check into `applyOwnerTransition` | Shared with replay; a log that already holds such a grant would stop loading. |

## PR A: writer {#pr-a}

Branch `fix/antalya-26.8/cas-precommit-superseded-build` from `antalya-26.8`. Commit A1 is a cherry-pick of
`6b746bd9b38f` with the changes listed under it.

### A1. Refuse a precommit of a superseded build (CAS-391 criteria 1 and 2) {#a1}

Kept from PR 3011: the closure check in `precommitAdd` (`Txn.cpp:848-858`), the save and restore of the
intent, the hook `setPrecommitBeforeAppendHookForTest`, the tests of suite `CASRefWriterRemount`.

Changes to the cherry-pick:

- **Ledger assertion.** In the per-item loop of the flush, after `item_ops = it->build_ops(working)`
  (`Ledger.cpp:3873`) and inside the same `try`: for every op whose shape is `AddPrecommit`, require
  `op.new_binding->manifest_ref.writer_epoch >= nextRefSlot(working, life_epoch).id.writer_epoch`. A violation
  throws `Exception(LOGICAL_ERROR)` naming both epochs; in a release build it fails that item only. This is
  the GC invariant ("a grant is not older than its record"), one-sided on purpose: a newer manifest in an older
  chain is the safe direction. The equality and the retry of CAS-391 criterion 1 are the closure's job. Replay
  does not run this loop.
- **Test helpers.** The `publishCommittedOps` callers of fact 3 take the manifest epoch from the publishing
  mount (`liveWriterEpoch`) instead of `1`. One caller with a deliberately older epoch stays, in test 3.
- **One message.** `requireAlive` (`Txn.cpp:264-267`) and the closure build the "belongs to a superseded mount
  incarnation" text through one static helper in `Txn.cpp`.
- **Closure comment.** It says which case this check decides (a caller that reaches a runtime created after the
  remount) and that a runtime captured before the remount is refused by `superseded_by_remount`
  (`Ledger.cpp:3677`, `:4247`).
- **`promote` comment.** One sentence at `Txn.cpp:967`: the closure needs no epoch check because it requires
  the exact live precommit binding, and a live binding protects its manifest in both the fold and the sweep.
- **ProfileEvent** `CASPrecommitRefusedSupersededBuild`, incremented in the closure before the throw. Declared
  next to `CASRefAppendPreAttemptRefused` in `src/Common/ProfileEvents.cpp`; listed in
  `docs/en/antalya/metrics_and_events.md`.
- **Test fixes** in the writer tests:
  - `PrecommitStalledAcrossARemountIsRefused`: after the refusal a fresh build of the same content under the
    live epoch precommits and promotes (CAS-391 criterion 2).
  - `RefusedStalledPrecommitFailsAloneInItsBatch`: the `ASSERT_TRUE` inside the `void` lambda becomes a flag
    the test body asserts; the `yield` spin is replaced by a signal from the existing
    `FollowerWaitPhase::Queued` hook (`Ledger.cpp:2624-2629`); the closure records its thread id.
  - `RefusedStalledPrecommitLeavesNoDuty`: the message "stays pinned" is corrected to match its equality.
  - `PrecommitWithoutARemountAppendsOnce`: the `RecordProperty("journal", ...)` dump is removed; the test
    asserts the count of ref-log `PUT`s from the journal.
  - `EpochPublishedWithoutARemountRefusesTheStalledPrecommit` is deleted: production cannot reach that seam and
    the test repeats `PrecommitStalledAcrossARemountIsRefused`.

`RefAdmissionRefusedException` keeps its name. Its contract is "this item's mutation was certainly not
submitted"; A4 adds throwers under the same contract.

### A2. A log that holds a cross-epoch grant still loads (CAS-391 criterion 3, first half; criterion 4) {#a2}

- A compatibility test, green before and after: in `src/Disks/tests/gtest_cas_ref_statemachine.cpp`, modelled
  on `CASRefStateMachine.TrustedReplayEquivalentToLiveAppendOnValidTail` (`:1023`), a hand-built tail with a
  transaction id in epoch 2 that adds a precommit for `manifestRef(1, 1, 1)`; trusted replay does not throw and
  the binding is present. It pins that the A1 assertion never moves into replay.
- TLA: a comment at `OpIssue` in `docs/superpowers/models/CaGcRootLocalPartManifestCore.tla:251` names the two
  code sites. That file lives on branch `cas-gc-rebuild` of the `master` worktree, not in the PR branch; the
  comment is a separate commit there. No model change.

### A3. A superseded build starts no namespace birth (part of CAS-379) {#a3}

- **`expected_writer_epoch`.** `Pool::appendRefOps` and `CasRefLedger::appendRefOps` take
  `std::optional<uint64_t> expected_writer_epoch` (last, default `nullopt`). `precommitAdd` and `promote` pass
  the build's epoch. The ledger passes it to `acquireMutableRefTableRuntime` and on to `namespaceLife`.
- **Where it is checked.** Only on the branch of `namespaceLife` that is about to call `resolveNamespaceLife`
  (`Ledger.cpp:5782-5785`): after the generation capture at `:5772` and the catalog read, when the name has no
  `Live` row. If the value is set and differs from `live_epoch_fn()`, `throwAdmissionRefused` with the A1
  message. A name with a `Live` row takes the path it takes today, so `promote` and `precommitAdd` on an
  existing namespace are unchanged and still reach their closures.
- **Why this order.** A generation captured before the remount's re-arm cannot authorize the catalog write
  (`refuseUnlessAdmitted`, the creator fence). A generation captured after it implies the new epoch is already
  published (fact 1), so the compare sees it.
- **What it guarantees.** A stale build's own request does not start a catalog birth under a successor
  generation. It does not guarantee that a refused build left no namespace: a birth that completed under the
  old fence, followed by a remount before the closure, still leaves an empty `Live` row. The closure check of
  A1 stays the safety line.

Recorded in CAS-379, not fixed: that remaining window; and a build cancelled by `DROP` can still give birth to
a `Live` row before its closure or the next `requireAlive` refuses it. Both need the build to carry its
namespace life (criterion 2, CAS-42).

### A4. The writer deletes a body it provably owns alone (CAS-624) {#a4}

Rule: a refusal whose contract is "this item's mutation was certainly not submitted" means this invocation
made no grant, so `precommitAdd` restores the previous intent exactly, as it does today. The writer may remove
bodies only from its own staged list and only when the restored state is `NotAttempted`: then no record of
this build names them, and no other build can (`id_staged_by_this_txn`). An earlier `Durable` or `Uncertain`
duty survives the restore and keeps its body. `PartWriteTxn` is not copyable because of its `std::atomic`
member; A4 adds explicit `= delete` copy operations so that stays true. The removal is best effort.

- **Typed refusal for "nothing sent".** These arms complete their items with `RefAdmissionRefusedException`
  built from the same retry-later:
  - `Ledger.cpp:4704-4732`, give-up with `!sent_any`. The message gains the give-up reason (fence lost or
    deadline, with the deadline source). A code comment states the chunk argument of fact 7.
  - `Ledger.cpp:4247-4253`, superseded before id allocation.
  - `Ledger.cpp:3928-3932`, preceding chunk did not commit.
  Not typed, on purpose: the `Refused` arm (`:4660`), whose request was sent; the earlier fence-loss and
  supersession gates (`:3663-3683`, `:3746-3752`). A precommit refused there stays `Uncertain` and keeps its
  body, as today. CAS-624's note lists these sites.
- **Which failures restore the previous intent.** Only `RefAdmissionRefusedException`: the three arms above, the
  closure refusal of A1, the pre-birth refusal of A3 and the existing `throwAdmissionRefused` callers. Every
  other failure keeps `Uncertain`, the body and the removal duty: the A1 ledger `LOGICAL_ERROR`,
  `LIMIT_EXCEEDED`, snapshot and prepare errors, any wedge. The rule is not widened to "any exception from
  `build_ops`".
- **`abandon` for a superseded build.** A new arm after the cancelled arm and before `requireAlive`: when the
  build is `alive`, its epoch differs from the live epoch and `precommit_state == NotAttempted`, do what the
  cancelled arm
  does: `alive = false`, retire the build sequence, `cleanupStagedManifestDebrisBestEffort`, emit `BuildAbort`
  with outcome `superseded`. With `Uncertain` or `Durable` nothing changes: `requireAlive` throws and the
  destructor's duty path applies.
- **Why the delete is safe for a superseded build.** No grant exists and none can be made (A1). The orphan
  sweep may remove the same key concurrently; both sides use a conditional remove and tolerate an absent
  object (`Sweep.cpp:688-690`, fact 6). Manifest keys are not reused. A fenced-out mount's requests are refused
  and the cleanup swallows the refusal.
- **Events say what happened.** The removal closure in `abandon` (`Txn.cpp:1256-1270`) reports whether it
  returned an op. `precommit_removed` is emitted only after a successful append of an op. The `build_abort`
  reason has four texts: removal appended, body left for GC; no binding found, body left for the orphan
  sweep; no precommit attempted, staged bodies removed best-effort; no outstanding precommit removal (entered
  with `Settled`, as after a `promote`). None claims a delete it did not observe.

### A5. The stale-precommit sweep stays on its runtime (CAS-548); a test for the remount handover (CAS-350) {#a5}

- `sweepStalePrecommitsNow` (`Ledger.cpp:5553`) appends through `appendRefOpsOnRuntime(ns, rt, ...)` with
  `MutationScope::wholeShard()`, the origin and `kind` it uses today, `skip_stale_precommit_sweep = true` and
  `terminal_removal_authorized = false`. The last flag must stay `false`: `true` would let the sweep append on
  a namespace under removal.
- A superseded `rt` then fails at the flush gate with retry-later. `sweepStalePrecommitsNow` lets it
  propagate; `maybeSweepStalePrecommits` (`Ledger.cpp:5448`) re-arms the flag on the old runtime as for any
  failed attempt. A mutation caller gets retry-later, a read caller counts `CASRefSweepDeferred`
  (`:5437-5446`). The new mount's runtime runs its own sweep.
- The comment on `appendRefOpsOnRuntime` (`Pool/CasRefLedger.h:1066-1070`) names both users.
- One test hook in `sweepStalePrecommitsNow`, after the chunk selection and before the append.
- CAS-350 gets a test only; the production order it asks for is in `ensureEpochOpenForAppend`
  (`Ledger.cpp:3243-3310`). One test hook there, before the epoch read. The task's criterion 3 (the reacquire
  path) is not addressed; CAS-350 stays open with a note.

### Tests of PR A, in the order they are written {#a-tests}

"Red" = fails before its commit. "Compat" = green before and after, pins behaviour the commit must not change.
Helpers are those of the writer tests (`beforePrecommitAppend`, `remountOf`, `admissionRefusalOf`, `grantsOf`,
`fenceOutRefMount`, `readCatalogForTest`) unless named. A test that expects `LOGICAL_ERROR` is a death test in
debug and sanitizer builds and an exception test in release, split as the suite already does.

| № | Commit | Kind | Suite.Test | Asserts |
|---|---|---|---|---|
| 1 | A1 | red (PR 3011) | `CASRefWriterRemount.PrecommitStalledAcrossARemountIsRefused` | typed refusal; `grantsOf == 0`; `CASPrecommitRefusedSupersededBuild` +1; a fresh build then publishes |
| 2 | A1 | red (PR 3011) | `CASRefWriterRemount.RefusedStalledPrecommitFailsAloneInItsBatch` | the healthy item is appended; the stale closure ran on the leader's thread |
| 3 | A1 | red | `CASRefWriterAppendLane.OlderEpochPrecommitOpIsRefusedByTheLedger`, modelled on `InvalidBatchEntryGetsOwnExceptionBatchSurvives` (`:2265`) | an `AddPrecommit` for an older-epoch manifest ends in `LOGICAL_ERROR`; the release variant also checks that a neighbour in the batch is appended |
| 4 | A1 | red | `CASRefWriterRemount.SupersededBuildReAddingALiveTargetIsRefused` | the epoch refusal precedes the idempotent re-add arm |
| 5 | A2 | compat | `CASRefStateMachine.TrustedReplayAcceptsACrossEpochPrecommit` | replay loads; binding present |
| 6 | A3 | red | `CASRefWriterRemount.StalledFirstPrecommitStartsNoNamespaceBirth` | build made with bare `beginPartWrite` on a name with no catalog row (`startBuildFor` would create it); parked before the append across a remount; after the refusal `readCatalogForTest` has no row for the name and the journal has no `_ckpt` write for it |
| 7 | A3 | compat | `CASRefWriterRemount.PromoteStalledAcrossARemountAfterTheStaleSweepIsRefused` (`:6739`), unchanged | `promote` on an existing namespace still reaches its closure |
| 8 | A4 | red | `CASRefInstallSafety.PreAttemptRefusedPrecommitIsAbandonedWithItsBody` (new, in `gtest_cas_ref_install_safety.cpp`; warm the namespace and lane under a healthy lease as `PreAttemptRefusalDoesNotWedgeTheLane` (`:330`) does, then shorten the lease; I/O is counted under the catalogued life's log prefix, not `fixtureLife(ns)`, with a positive seed-write baseline) | typed refusal; `CASRefAppendPreAttemptRefused` +1; no ref-log `PUT`; state `NotAttempted`; after the lease is restored `abandon` removes the staged body |
| 9 | A4 | compat | `CASRefInstallSafety.UncertainPrecommitThatNeverLandedStillAbandonsCleanly` (`:1033`), unchanged | its refusal is not one of the typed arms: state stays `Uncertain`; one added `HEAD` shows the body kept |
| 10 | A4 | red | `CASRefWriterRemount.RefusedStalledPrecommitLeavesNoDuty` (expectation flipped) | `abandon` returns; the staged body is gone; no duty; build sequence retired |
| 11 | A4 | red | `CASRefWriter.AbandonEventsNameWhatWasDone` | no `precommit_removed` when no op was appended; the four `build_abort` reasons; a second `abandon` after a remount does not clean or emit again |
| 12 | A4 | compat | `CASRefWriterRemount.SupersededBuildWithUncertainPrecommitKeepsItsBody` | `abandon` throws; the body stays; the duty is enqueued |
| 13 | A5 | red | `CASRefWriterStalePrecommitSweep.RemountDuringTheSweepEndsIt` (uses the new sweep hook: remount after the first chunk selection; the hook fails the test on its 4th firing) | the triggering mutation gets retry-later; the old sweep submits no item to the successor runtime |
| 14 | A5 | compat | `CASRefWriterRemount.AdmittedFlushAtARemountStartRetriesLater` (flush admitted and parked before the epoch read; new epoch published while the old runtime is attached; then released) | retry-later; `CASRefAppendSealRejected` unchanged |

If test 13 is not red before A5, stop and report: fact 8 is then wrong and A5 needs a new argument.

### Risks of PR A {#a-risks}

- **A1 ledger assertion fires on a legitimate append.** No production producer can trigger it (fact 3). Test
  helpers could; the `CAS*` gate under ASan, where `LOGICAL_ERROR` aborts, finds every one.
- **A3 signature change.** `appendRefOps` has callers in `Txn.cpp`, `Parts/PartFolderAccess.cpp`,
  `Pool/CasPool.cpp` and `Ledger.cpp`. The new parameter is last and defaulted; only `precommitAdd` and
  `promote` pass it.
- **A4 typed refusal changes a catch.** The type is caught by type in `Txn.cpp:904` and in the test helper
  `admissionRefusalOf` (writer tests `:6824`). Catch sites that match by error code
  (`ContentAddressedMetadataStorage.cpp:2376-2395`, `:2498-2507`, `Gc/CasGcScheduler.cpp:48`) see the same code
  and text.
- **Rolling upgrade.** The fix is per binary. A writer not yet restarted keeps the old window.

## PR B: sweep {#pr-b}

Branch `work/antalya-26.8/cas-gc-orphan-sweep-premise-first` from `antalya-26.8`. Commit B1 is a cherry-pick of
`3208f663f71a` with the changes below. If the cherry-pick needs PR 3000 (5 lines of
`src/Disks/tests/gtest_cas_orphan_sweep_requests.cpp`), resolve the test lines to the `antalya-26.8` side; do
not stack on PR 3000.

### B1. Skip the view for a missing coverage row and rule 1 only {#b1}

In `planManifestCursorPage` (`Sweep.cpp:812-836`):

- The existing guard stays: the block runs only for a catalogued namespace with no view on this page.
- The pre-view call passes `&retain_class`. The key is retained before the view in two cases only: the view
  has no coverage row (`!view.coverage`), or the class is `SweepRetainClass::UnconsumedSeal`. A coverage row
  classified `Absent` also reports `NoCoverage` (`Sweep.cpp:493-496`) and is not a shortcut. Any other
  outcome, a pass included, falls through to the path that existed before PR 3011: budget, view, active-set
  skip, full premise.
- Counting of a pre-view retain, in two new counters (field and metric each; together they replace
  `retained_before_view`). Each counts floor-eligible keys of a catalogued namespace that reach the pre-view
  check. Neither is a `retained_*` metric, because the keys may be live parts; both stay in `skipped`.
  - a missing coverage row: `skipped_no_coverage`;
  - `UnconsumedSeal`: `skipped_unfolded_epoch`.
  The existing `retained_*` increment sites are not touched.
- `coverageOf` takes the `CatalogEntry *` the page already resolved (`Sweep.cpp:813`). The other callers
  (`:390`, `:592`) have the entry too. `namespaceFoldView` (`:411-420`) has no caller and is deleted with its
  declaration.
- The per-key `LOG_DEBUG` of the pre-view refusal becomes one line per namespace per page, written at the
  namespace's first refused key, with the reason text.
- Comments: the new block states the argument of [Risks of PR B](#b-risks). The header comment of
  `manifestDeletionPremise` (`Gc/CasOrphanManifestSweep.h:83-103`) says a caller may pass a view without
  `tail_removal_targets` and may then act only on a refusal. "ONE predicate both sweep paths call" becomes a
  count-free sentence. The comment at `Gc/CasOrphanManifestSweep.h:118-125` no longer calls the `retained_*`
  counters the only report of the page.
- `Gc.cpp:1695-1707`: metric renamed; the comment says what a row with every `retained_*` at zero means.
- `reportSweepRetention` (`Gc.cpp:4828-4860`): the line's tail gains the two `skipped_*` counts. They do not
  take part in `topRetainReason` and do not trigger the line: when no `retained_*` class is set it is still
  not written, or a healthy pool would log it every 64 passes. The line prints the top reason only, as today.

Left as is: `sweepNamespace` (`Sweep.cpp:576-672`) builds its view first; it serves one namespace for
`Tools/CasDecommission.cpp:453`. One comment says so.

### B2. Tests {#b2}

In `src/Disks/tests/gtest_cas_orphan_sweep_requests.cpp` and `gtest_cas_sweep_deletion_premise.cpp`.
"Red" = fails on `3208f663f71a`.

| № | Kind | Suite.Test | Asserts |
|---|---|---|---|
| 1 | red | `CASSweepDeletionPremise.DistinctRetainReasonsLandInDistinctCounters` (namespace budget raised to 2, a third namespace left beyond it, so the held namespace reaches its view) | `retained_hold == 1`; `retained_work_budget` for the third |
| 2 | red | `CASOrphanSweepRequests.FloorIsReadOncePerNamespacePerPage`, `RetainedKeysCostNoBodyRead`, `MountVanishingMidPageKeepsTheDecisionsOfTheFloorAsRead` | `skipped_no_coverage == 24` (the floor-eligible keys of 50 listed); `retained_no_coverage == 0`; no ref-log `GET`; the absent-floor control stays at zero |
| 2a | red | `CASSweepDeletionPremise.AbsentClassifiedCoverageStillBuildsTheView` (new) | a coverage row classified `Absent` takes the old path: the view is built, the budget slot is spent |
| 2b | red | `CASSweepDeletionPremise.UncoveredNamespaceDoesNotHideAHold` (new) | one uncovered namespace with many keys and one held namespace with one unowned key: top reason `Hold`; the line is written and its tail carries `skipped_no_coverage`; a page with the uncovered namespace alone writes no line |
| 2c | red | `CASSweepDeletionPremise.ConsecutiveRoundsSurviveAnOrphanOfAnEmptyRefStream` (`gtest_cas_sweep_deletion_premise.cpp:325-356`, its final direct-page assertion included) | round 1 `skipped_no_coverage`, rounds 2 and 3 `skipped_unfolded_epoch`; no sum over the removed metric |
| 3 | compat | `CASSweepDeletionPremise.TailRemovalTargetIsRetainedOnThePagePath` (new) | a tail-removal target is not deleted on the page path. The class counter is asserted on the predicate only: the page skips active-set keys before the full premise, so `retained_tail_removal` cannot rise there |
| 4 | compat | `CASOrphanSweepRequests.OwnedOlderEpochKeysSurviveTheView` (new; own seeding, not `CurrentEpochFixture`: an owner chain in epoch 1, a cursor in epoch 2, three owned epoch-1 keys and one unowned) | the unowned key is the only nomination; the view is built once; `sweep_namespaces_used == 1` |
| 5 | compat | `CASOrphanSweepRequests.HoldArrivingAtTheResampleRetains` (new; `SweepReadHookBackend` from `src/Disks/tests/cas_sweep_test_support.h` swaps the adopted seal to a held one at the resample; the key is of an older epoch so it reaches the view) | `retained_hold` counts the key; nothing nominated |
| 6 | red | `CASOrphanSweepRequests.CurrentEpochPageBuildsNoProtectionView` | adds `skipped_unfolded_epoch` equal to the floor-eligible keys; the page wraps with an empty `next_cursor` |
| 7 | compat | `CASOrphanSweepRequests.SecondPageOfCurrentEpochKeysBuildsNoView` (new; `CurrentEpochFixture` with a list limit that splits it in two pages) | no ref-log `GET` on either page; the first page's `next_cursor` is its last listed key |
| 8 | red | `CASSweepDeletionPremise.NamespaceRefusedBeforeTheViewSpendsNoBudget`, `UncataloguedNamespaceIsChargedTheBudgetAtItsFirstKey`, and the direct-page assertions at `gtest_cas_sweep_deletion_premise.cpp:306-314` and `gtest_cas_orphan_sweep_requests.cpp:782-795` | every read of `retained_before_view` is migrated: `skipped_unfolded_epoch == 1` for the seeded zero-cursor and same-epoch refusals; both `skipped_*` counters zero for the uncatalogued-budget and older-key-first controls |
| 9 | compat | `CASOrphanSweepRequests.RoundsOverOneEpochWalkNoChain` (new; GC lease established, then `seedFoldCursorForTest` with a cursor in the keys' epoch; three rounds, the clock advanced until each sweep is due) | a positive `listed` and zero ref-log `GET`s from the sweep in every round. `GcRoundsOverAQuietGenerationThreeNamespaceWasteFewReads` keeps its bounds |
| 10 | red | `PageOutcome` and `outcomeOf` (`gtest_cas_orphan_sweep_requests.cpp:429-442`, `:502-514`) | carry both `skipped_*` counters; the width comparison seeds a positive count of each |
| 11 | red | `CASSweepDeletionPremise.TheRetentionSummaryAndPhaseRowCountTheWorkBudgetClass` plus one new case | the line carries the new tail; a page with only `skipped_*` counts writes no line |

### B3. Docs, changelog, measurement {#b3}

- `docs/en/antalya/cas/architecture/manifests-and-refs.md:121-150`: the flowchart gains the pre-view check; one
  sentence on the budget.
- `docs/en/antalya/cas/architecture/garbage-collection.md:813-822`: replaces the `retained_before_view`
  paragraph. `skipped_no_coverage` and `skipped_unfolded_epoch` count floor-eligible keys of a catalogued
  namespace refused before a view existed for it on that page, for a missing coverage row and by rule 1.
  Both include live parts. `skipped_unfolded_epoch` depends on page order: after an older key builds the view,
  same-epoch live keys take the active-set skip and same-epoch debris goes to `retained_unconsumed_seal`.
- Changelog entry states the two conditions: the catalogued namespace has no coverage row yet; or its
  coverage is `Folded` or `Unchanged`, not held, and every floor-eligible key of it on the page is of the
  cursor's epoch or later.
- **Measurement, required before the PR leaves draft.** `utils/ca-soak/gc-bench/drainbench.py` gains a restart
  step (`docker restart` and a wait for a GC leader, as `utils/ca-soak/gc-bench/bigpool.py:246-266`). S3, the
  drain of the PR 3011 description (795 parts, `cas_gc_io_concurrency` 48), base `antalya-26.8` against the
  branch, two runs each:
  1. load with GC stopped, then drain (the PR 3011 case);
  2. load, one GC round, then drain;
  3. load, restart, one `INSERT` per table, one GC round, then drain.
  Rules of the measurement:
  - Rounds are matched, not selected by outcome. A measured round is one where the sweep is due
    (`Gc/CasOrphanManifestSweepSchedule.cpp:18-31`) and its row has `listed > 0`; the same round of the same
    case is taken on both binaries. A round with every refusal counter at zero is a valid result and is kept.
  - Recorded per measured round on both binaries: the target namespaces, the input cursor of the page, the
    count of floor-eligible keys, and for each target namespace the coverage row and cursor of the seal the
    round adopted before it.
  - Per run: seconds of each round's `fold_reduce`; from the sweep row `listed`, `skipped`, the `retained_*`
    classes and, on the branch, the two `skipped_*` counters (the base has none: "not available").
  - A saving is attributed to a shortcut only when the branch's counter for that shortcut is positive in that
    round. A page with both shortcuts or with keys that reached the view is reported as mixed.
  - There is no chain-walk counter. The proxy, on both binaries: wall samples (`Real`, 20 Hz) of the GC leader
    thread inside the measured round's `fold_reduce` time window, full stacks; the reported figure is the share
    of those samples with `walkRefChain` under the sweep page. `utils/ca-soak/gc-bench/gcstacks.sh` merges
    rounds and truncates stacks, so the bench gets a query for this, selecting by thread and by the window
    from `system.cas_gc_log`.
  The PR text gives the saving per case with the class that produced it. Case 3 is expected to show none.

### Risks of PR B {#b-risks}

- **Delete direction.** The early exit only retains. A key of a catalogued namespace that is deleted went
  through the unchanged path: view, active-set skip, full premise, floor. A key of an uncatalogued namespace
  is decided as before PR 3011, without a view, after the floor and the catalog recheck. The set of keys deleted in one page or round is not a subset of
  the old one: a namespace refused before the view spends no slot of `gc_round_sweep_namespace_budget` and no
  recovery budget, so a later namespace can get its view, and its deletions, a round sooner
  (`NamespaceRefusedBeforeTheViewSpendsNoBudget` shows it).
- **Stale refusal.** The pre-view refusal uses the page's adopted coverage; the old path could resample a newer
  one inside the view and pass the key. Such a key waits for the next visit of the cursor.
- **Detection moved.** For a namespace whose keys are all refused before the view, the page no longer reads
  `_ckpt` or walks the chain, so "required `_ckpt` is absent" and "protection view unavailable" are reported by
  the sweep only when a key of that namespace reaches the view. The fold reads the same chain, but can defer a
  namespace when its probe budget runs out (`Gc.cpp:2994-2998`).

## Dispositions of review findings not fixed {#dispositions}

| Finding | Disposition |
|---|---|
| Invariant enforced in one closure (`17_premise_audit.md`) | A1 ledger assertion |
| Refused first precommit leaves an empty namespace (`codex_astra.out`) | A3 narrows it; the rest is CAS-379 criterion 2 |
| Second `precommitAdd` rollback is unreachable in production (`03_ockham.md`) | stays; CAS-196 |
| `retained_tail_removal` cannot rise on the page path | pre-existing; recorded in CAS-358 |
| For keys refused before the view is built, an unowned body is not told apart from a live part in metrics | recorded in CAS-626 |
| Sweep diagnostics for a fully refused namespace arrive later | accepted, see risks |
| `skipped_unfolded_epoch` depends on page order | documented in B3 |
| A namespace that never gets a coverage row no longer reaches the log line through live or unowned keys | accepted with option C; `skipped_no_coverage` in the phase row |
| No ProfileEvent or `cas_log` row for the writer refusal (`08_operability.md`) | ProfileEvent in A1; no `cas_log` row: the refused build emits `build_abort` with outcome `superseded` (A4) |

## Backlog updates {#backlog}

Made through the `backlog` CLI when the PRs merge. No task is created.

| Task | Update |
|---|---|
| CAS-391 | criteria 1, 2, 3 (first half) and 4 done by PR A; open for the `cas-fsck` check. Note: the writer check is equality with retry; the ledger assertion is one-sided (`>=`) |
| CAS-379 | notes: remount form closed for `precommitAdd`; `promote` safe by its owner guard; pre-birth check added and what it does not cover; criterion 2 open |
| CAS-624, CAS-548 | Done by PR A; CAS-624 note lists the refusal sites that stay `Uncertain` |
| CAS-350 | note: test added; criterion 3 open |
| CAS-196 | note: PR A keeps the second-call restore; criterion 2 needs the "slot used" state; `ARefusedSecondPrecommitKeepsTheDurableDuty` becomes "second call refused" once the guard exists |
| CAS-515 | note: a build cancelled by `DROP` is one more source of an empty `Live` row |
| CAS-358 | note: PR B removes the view build for uncovered and rule-1-refused namespaces; the snapshot owner view stays open; `retained_tail_removal` on the page path |
| CAS-626 | note: for keys refused before the view is built, unowned bodies count in `skipped_*` together with live parts; after an older key builds the view they still reach `retained_unconsumed_seal` |
| CAS-533 | note: PR B does not hand the fold's live set to the sweep |

## Left to the builder {#builder}

- Names of locals and of the two test hooks; exact message texts beyond the fields this spec names.
- How the removal closure reports "an op was returned" to `abandon`.
- The seeding code of the new sweep tests.
- The split of B1 into commits, as long as code, tests and docs can each be read alone.

## Gates {#gates}

Per PR, on the exact pushed tree: unit gate `CAS*` in release and under ASan + UBSan; the Fast test
configuration compiles; `ci/jobs/check_style.py`; the CAS regression job ticked in the PR template. PR B also
needs the measurement of B3.
