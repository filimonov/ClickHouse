# Verdict — rework

Revision 2 fixes several important mistakes in the first design. The treatment of the adopted rows, the separation of read failures from decode failures, and the narrower algorithm change are substantial improvements.

Three claims still need design work. A2 can widen the lost-manifest exposure. A3 does not rule out a second unbounded wait. Several monitoring fixes cannot be tested as specified.

I found no new way to delete a referenced body on a store that preserves acknowledged objects, given a valid ref history and an authoritative recovered owner state. That qualification matters.

I reviewed the design against `87a4515908ab`. File names below use the spec's `CA/` abbreviation. Test file names without a path are under `src/Disks/tests/`. Monitoring files are under `utils/cas-monitoring/`.

## Findings

### 1. Major — DESIGN — A2, residual exposure and safety argument, lines 354–390, 418–420, 757–759

**The loss sequence exists without a rebuild. The conclusion that A2 adds no exposure does not follow.** I found two differences that affect the outcome or the time to deletion.

**A rebuild can resolve a hold that would suppress every regular deletion.**

Take two lives in one pool.

- Life A has a `candidate(t)` and no intent. Its original manifest has been reclaimed.
- Life B has a committed-owner removal whose manifest is missing. A regular fold has held B at that removal.
- A rebuild recovers B through the removal. There is no longer an owner of B's missing manifest at the chain end.
- A2 carries A's candidate and the rebuild resolves B's hold.
- A writer in A reuses `t`. Its manifest is lost, its build retires, and a regular fold skips its precommit.
- The next destructive rounds can delete `t`.

Without the rebuild, B continues to hold. The same loss and restoration in A need not result in a deletion.

The relevant code is `Gc/CasGc.cpp:4494-4529,4565-4571` for the hold, `:5134,5158-5165,5205` for global suppression, `:7431-7460` for the held life's rebuild, and `:7575-7591` for resolving the hold. The last of these contradicts A1 table 4.

This example introduces no new individual row kind. It produces a combination of coverage and surviving rows that the regular fold cannot reach from that history while B's problem persists.

**A rebuild can advance a candidate in the deletion queue.**

A regular round remembers the last position that used its create budget. Rebuild resets both rotating positions.

Use a create budget of one. Let a low-sorting candidate have an unconfirmed create that did not land. The remembered position is at or above that candidate. Several candidates sort after it. Arrange the writer and missing-manifest sequence for the low candidate.

Without a rebuild, subsequent rounds serve the higher candidates before wrapping. After A2, the first available create slot can go to the low candidate. With sufficient redelete budget, its body can disappear earlier, even allowing a tick for the rebuild.

See `Gc/CasBlobInDegree.h:427-450`, `Gc/CasBlobInDegree.cpp:710-712,1023-1026`, `Gc/CasGc.cpp:1701-1704,2238-2241,7746-7750`. `gtest_cas_gc_rebuild_round.cpp:718-765` deliberately pins the restart.

A second timing difference exists even without budget pressure. A rebuild can read a promoted owner's manifest while it is readable, check it without counting it, and keep the old cursor. An ordinary fold at that point would have installed its edge. A later fold can encounter the disappearance instead. See `Gc/CasGc.cpp:6871-6877,7512-7513,7546-7547`.

**Fix.** Keep the decided carry mechanism. Replace the equivalence claim with the narrower result in check 1 below. State these differences in the cost of OD-2 and OD-5. Include hold resolution and rotating budgets in the adversarial review. Add a differential test with the same initial pool and two schedules. Include a positive control where the manifest stays readable.

This finding satisfies the spec's own condition at lines 418–420 for separating A2.

### 2. Major — DESIGN — A1, conversion at the read boundary, lines 156–171, 195–204

**The conversion must preserve the query's stored exception.**

A backend call can throw the exception stored by a killed query. The code of that exception can be `CORRUPTED_DATA`. Its identity is meaningful to the request engine.

`Backend/CasOwner.cpp:108-125` compares `std::exception_ptr` values. `src/IO/ReadBufferFromS3.cpp:413-418` can throw the query's cancellation cause. `Backend/CasRequests.h:696-718` and `Backend/CasRequests.cpp:1264-1286` handle that cause separately from a deterministic local failure. The run reader also makes this distinction at `Gc/CasBlobInDegree.cpp:209-214`.

Rebuilding the exception with the same text and the new code loses its identity. It can change the resolution of an owed read and the result reported to a cancelled query.

`gtest_cas_ref_writer.cpp:9416-9468` already injects this case. Its assertions on text and checkpoint read count would allow a replacement exception with the same message.

**Fix.** Before converting any of the four codes at any of the five boundaries, check `isQueryStoredCause(std::current_exception())`. Preserve that exception with a bare rethrow. Cover the original identity and code on plain reads, settlement reads, stream opens and refills. Keep the dedicated deterministic code for actual backend failures.

### 3. Major — DESIGN — A2, adopted-run reader and failure handling, lines 327–333, 392–408, 434–438

**The proposed reader does not provide the stated cancellation or absence contract.**

`AdoptedRunReader::RunPolicy` is `std::function<Retry()>`. It is consulted once per run open. See `Gc/CasBlobInDegree.h:194-211` and `Gc/CasBlobInDegree.cpp:282-287`. Fsck supplies a deadline-bound retry policy at `Tools/CasFsck.cpp:854-856`.

The rebuild's `throw_unless_may_continue` returns `void` at `Gc/CasGc.cpp:6978-6982`. Passing it directly does not compile. Wrapping it in a function returning `Retry` still leaves a long, already opened run without a row-level stop check.

There is also no typed distinction between an absent run and corruption in `OnRefusal::Report`. `refuseAbsentRun` returns before calling `context.on_absent_run` in that mode. Both cases produce a key and a message. See `Gc/CasBlobInDegree.cpp:198-217,290-300`.

The existing `throwIfStateMoved` is insufficient for the proposed absence policy. Its state probe catches an error, logs it and returns at `Gc/CasGc.cpp:6517-6533`. A failed probe cannot establish that the state has stayed put.

**Fix.**

- Check the round stop before each open and retry, and periodically while draining rows. Reuse the merge's 256-step bound at `Gc/CasBlobInDegree.h:579-583` and `Gc/CasBlobInDegree.cpp:1041-1048`.
- State the bound in work between checks. An outstanding backend operation can still take time.
- Give absence a typed result or an explicit callback that runs in the selected mode.
- Require a successful comparison with the current leased state token before refusing an absent run. Propagate probe errors.
- Drain the reader through its final `false`. The run checksum and shard summary are checked on that path at `Gc/CasBlobInDegree.cpp:255-279`.
- Stage rows privately until the entire shard passes. Discard the first attempt's prefix before rereading. Specify that differing failures on the two reads fail the round.

The second read is a useful safeguard. It provides limited evidence about persistent damage. Two short reads can still have the same symptom.

### 4. Major — DESIGN — A3, proof between the signals, lines 470–502, 515–527

**A second START can restore the original wait chain before STOP acquires `lifecycle_mutex`.**

The proof for one waiting START is sound. `start()` joins the old workers before changing the state back to `Running`. `requestStop()` changes the state under the scheduler mutex. See `Gc/CasGcScheduler.cpp:139-158,192-221`.

The following interleaving is still possible.

1. Rebuild R1 holds `gc_round_mutex`. RUN1 holds `gc_scheduler_mutex`. START1 holds `lifecycle_mutex`.
2. STOP gives its early signal. R1 ends. RUN1 finishes.
3. START1 joins the old workers and restarts the scheduler.
4. Before STOP gets `lifecycle_mutex`, REBUILD2 is admitted. R2 starts.
5. RUN2 acquires `gc_scheduler_mutex` and waits for R2.
6. START2 acquires `lifecycle_mutex` and waits for RUN2.
7. STOP cannot give its second signal.

There is no mutex ordering guarantee that excludes step 6. R2 can spend unbounded time in ref planning. `Gc/CasGc.cpp:7386-7392` says so explicitly.

The locks are at `ContentAddressedMetadataStorage.cpp:644-653,689-691,1153-1165,1194-1195` and `Gc/CasGcScheduler.cpp:708-714,788,835-848`.

The `shared_ptr` snapshot does address object lifetime. It does not solve the restart race.

**Fix.** Either serialize restart and new background admission against a pending STOP, or narrow the promised property to cancellation of the round observed by the first signal. State the remaining wait explicitly if choosing the latter. The current goals and non-goals promise reliable cancellation more generally.

The proposed restart test also needs a deterministic handoff point between START1 releasing the lifecycle lock and STOP taking it. A race between asynchronous test threads cannot force this order.

### 5. Major — DESIGN — A1, decision and retry definition, lines 58–79, 95–150, 748–756

**The `Retry` column mixes two questions.**

The spec defines `Retry` as whether a retry can change the outcome. It defines `no` by whether the same bytes decode the same way. These differ when the next round selects different evidence.

A simple example uses a bad cursor record above the previous snapshot. At the sampled checkpoint, the rebuild reads it and falls back. If a valid later snapshot advances beyond that cursor in the same epoch, the next rebuild does not read the cursor record. The damaged bytes can remain unchanged.

The two branches are at `Pool/CasRefProtocol.cpp:1092-1105,1108-1115`. The checkpoint is sampled again at `Gc/CasGc.cpp:2712-2745,7382-7388`.

A missing precommit body gives another direct counterexample. The rebuild's refusal itself instructs the operator to retry after abandonment or stale-precommit removal at `Gc/CasGc.cpp:7527-7537`.

The recovery and chain-end decisions can remain distinct. The assertion at line 756 that every cause a retry cures has been removed cannot stand alongside the current tables.

**Fix.** Define the columns separately.

- Does the same evidence produce the same result?
- Can a new checkpoint, changed owner set, new seal or later round avoid this evidence?
- What action does the rebuild take now?

Use `store` for an actual absence whose stability depends on store behavior. Disagreement between two observations is not proof of such an absence. Correct the individual rows in findings 6–9.

### 6. Major — FACT — A1, table 1 and recovery impact, lines 81–89, 214, 263–274

**Table 1 omits the recovery that precedes the second walk.**

| Spec row | Evidence and correction |
|---|---|
| 85 | `Pool/CasRefCkpt.cpp:23-30` also rejects an absent or `Creating` catalog row and an unsupported lifecycle. The catalog cut should exclude those paths. Mark them as such. `:30-49` checks checkpoint invariants, old-generation frontier constraints, the snapshot/seal collision and successor overflow. Add these exits. |
| 86 | `Gc/CasGc.cpp:2720-2738` catches a checkpoint decode exception and stores its message. `:7361-7364` raises `CORRUPTED_DATA` for that entry, including an unsupported checkpoint version. The round fails, but the original code is lost. |
| Missing | `Pool/CasRefProtocol.cpp:1136-1217` reads and validates the snapshot's witness log, its optional predecessor seal and the snapshot itself. Missing witnesses, invalid epoch linkage, missing snapshots, bad bytes and newer formats can all end recovery. |
| Missing | `Gc/CasGc.cpp:7386-7404` plans a stop and invokes bounded recovery. `Pool/CasRefProtocol.cpp:1265-1308` walks, applies records and finishes the recovered state. An error here can fail or restart recovery before `ownerChangesAbove` runs. |
| 87 | `Gc/CasGc.cpp:7405-7412` distinguishes exhausted restarts from a vanished checkpoint on reread. Both are retryable. Movement is checked at specific guarded failures and ends. It is not a universal catch for every error during recovery. |
| 88–89 | Propagation of ordinary request failures and the two unreachable absent-checkpoint branches are correctly described, subject to the query-cause exception in finding 2. |

The impact table at line 214 also overstates the reread. `Pool/CasRefProtocol.cpp:1295-1300` requires `replay_failed`, set only around `builder.applyOne` at `:1272-1279`. A backend throw at `:972` does not set it. The snapshot-base catch at `:1257-1262` and `Pool/CasRefLedger.cpp:1238-1249` do cover reads.

**Fix.** Add a compact table for grounding, snapshot validation, stop planning and replay. Distinguish the two walks in the fixtures. Arrange the injected failure on the read made by `ownerChangesAbove` at `Gc/CasGc.cpp:7435`, after successful recovery at `:7394`. In the moved-base test, move the checkpoint token and assert both the absence of a reread and the original failure.

### 7. Major — FACT — A1, tables 2 and 3, lines 91–125, 173–177

**The window census is closer, but the success paths, error sites and retry classifications still have gaps.**

| Spec row | Evidence and correction |
|---|---|
| 95 | Zero bypasses `resolveRefCursorSuccessor` at `Gc/CasGc.cpp:6751-6763`. The initial key is `{life_epoch, 1}`. The ordinary successor below a same-epoch snapshot is at `Pool/CasRefProtocol.cpp:1114-1115`. Separate the two. |
| Missing | A valid cursor record returns the ordinary successor or an epoch transition at `Pool/CasRefProtocol.cpp:1093-1105`. A backlink equal to the cursor returns the head and open transition at `:1124-1125`. A later backlink in the cursor epoch returns the ordinary successor at `:1130-1131`. Earlier epoch heads are followed at `:1132`. |
| 96–97 | Both terminal branches exist. A mismatch compares the replay endpoint and the cursor's terminal record. `Gc/CasGc.cpp:6769-6775` contains no evidence that a false 404 caused the difference. Classify this as inconsistent endpoints. |
| 98–100 | The absence and decode sites are right. The path can disappear after a snapshot advance. A newer format at the cursor becomes a hold today. The new code must preserve the actual failing key. `Pool/CasRefProtocol.cpp:1097-1098` does not put that key into the absence detail. |
| 101–104 | The four head cases and backlink checks are at `Pool/CasRefProtocol.cpp:1116-1132`. A later recovery plan can select different heads. The failure of a fixed head's bytes is deterministic. A missing head is an absence, and a newer head is an upgrade case. |
| 105 | Add ordinary-successor overflow at `Pool/CasRefProtocol.cpp:1086-1088`. `refChainSuccessor` and `refEpochTransitionOf` can throw at `:90-104`. `validateRefChainLink` runs in the window walk at `:994`, outside cursor resolution. Move it to table 3. |
| 106–107 | Correct for a genuine invalid read token and ordinary propagating failures. Do not extend the same base-case prediction to every backend exception code. |
| 113–114 | The decode catch at `Pool/CasRefProtocol.cpp:991-1006` covers the record decode, link validation and successor computation. The rebuild's disposition is at `Gc/CasGc.cpp:6813-6820`. Include structural errors explicitly. |
| 115 | The actual shape check is `Pool/CasRefProtocol.cpp:794` calling `Formats/CasRefLogFormat.cpp:579-589`. `:815` is a defensive exit for a future unhandled enum value. Separate the reachable error from the defensive one. |
| 116 | Passing the fixed end is checked at `Pool/CasRefProtocol.cpp:965-967`. A conflicting successor can also cause this. `store` is too narrow. |
| 117 | Both absence exits exist. At the fixed end the walk deliberately omits the read at `:968-972`. The frontier check at `:979-981` can therefore fail on a planned absence. Separate that case from an actual 404 below the planned end at `:982-984`. |
| 118 | Both frontier exits are present at `:1010-1015`. They are deterministic for the given frontier and chain, but a new recovery base can change the comparison. |
| 119 | `Gc/CasGc.cpp:6805-6810` compares the end kind and key. It does not establish a store fault. State the two compared values and the lack of agreement. |
| 120 | The count guard is correctly located and defensive under the single-owner invariant. |
| 121–122 | Correct with the qualification on error origin in finding 2. |

All five explicit `fail` exits of `walkRefChain` are now represented. The window visitor always returns `true` at `Gc/CasGc.cpp:6803`. Its origin has no checkpoint token at `:6751-6757`. `Stopped` and `BaseMoved` are therefore unavailable as normal returns of this window walk. State that when claiming completeness.

Lines 124–125 also give the wrong reason for `TOO_DEEP_RECURSION`. CAS uses the default JSON settings at `Formats/CasTextFormat.cpp:35-39,333-340`. `src/Formats/FormatSettings.h:309` sets `max_depth` to 1000. `src/IO/ReadHelpers.cpp:1894-1902` checks that limit before the stack check, whose first positive depth is 1024. The latter is unreachable on this path with these settings.

**Fix.** Apply the corrections above. Carry a failing record identifier with the hold cause where necessary. Keep the five explicit failure exits in the spec. Put normal traversal detail in a linked audit table if space is a concern.

### 8. Major — FACT — A1, table 4 and A2 row selection, lines 127–134, 298–307, 342–343

**An adopted hold is not always carried forward. The listing cases are incomplete.**

| State | Actual behavior |
|---|---|
| Adopted, unheld life | Reconstruct at the cursor if the window succeeds. A newly encountered life can start at zero. See `Gc/CasGc.cpp:7414-7455`. |
| Adopted, held life | Reconstruct at the recovered chain end. Keep the hold only when its offending position is above that end. Otherwise clear it. See `:7456-7464,7575-7591`. |
| Listed seal | Used for missing or undecodable state and for a readable generation-zero state. Holds are subject to the same position test. See `:7119-7135,7579-7589`. |
| No seal found by enumeration | Reconstruct at the chain end and report the inferred virgin baseline at `:7125-7128`. |
| Readable nonzero state names a missing or undecodable seal | Refuse the rebuild at `:7076-7092`. This is a separate outcome from enumeration finding no seal. |

The warning at `:7456-7460` is conditional on a prior row and a cursor below the recovered end. It is insufficient as the counting site for all chain-end lives.

**Fix.** Replace table 4. Define the `ReplayOwners` count as either all lives reconstructed at their ends or only lives that abandoned an earlier cursor. Count at the branch that selects the reconstruction, and give the metric a matching description. Use the same definition in A2 and the backlog.

### 9. Major — FACT — A1, table 5 and OD-1 cost, lines 136–150, 748–756

**The absent-manifest rows mix the owner's role at recovery with its role at the cut. The sweep guarantee is overstated.**

`planOwnerReads` has separate fields for role, `counted`, and `kind_at_cut` at `Gc/CasGc.cpp:6825-6841`.

| Spec row | Evidence and correction |
|---|---|
| 140 | A committed owner at the recovered end is checked even when it was added after the cursor. An absent body refuses the rebuild. A later removal or a changed owner set can change the next attempt's outcome. |
| 141 | A current precommit is read when counted at the cut. The refusal explicitly says that abandonment or stale-precommit cleanup can make a retry succeed at `:7527-7537`. Mark this `yes` under the current definition. |
| 142 | Correct for a current unfinished precommit added after the cut. The early `continue` is at `:6882-6883`. A promoted owner follows the committed path. |
| 143–144 | `:7541-7544` uses `removed_committed` from the window. An absent removed precommit is skipped. Its presence on a later read can still change the counted edges and statistics. The dash hides this difference. |
| 145–148 | The ref and namespace mismatches and decode dispositions are correct at `:2554-2565,7495-7509`. Separate current owner, removed owner and checked-only roles. A newer format under any role fails the round. |
| 149–150 | Correct. Refresh and admission run outside the manifest-decode catch at `:2578-2595,7510-7513`. The read is outside it at `:7491`. |
| Missing | A readable counted manifest contributes edges and sums. A readable checked-only manifest contributes neither. See `:7512-7513,7546-7552`. The second pass discards the first pass's partial deltas and counts at `:7556-7563`. |

The cost at lines 750–751 promises reclamation when the manifest exists. The orphan sweep needs more evidence. `Gc/CasOrphanManifestSweep.cpp:480-501` requires suitable coverage and a cursor in a strictly later epoch. `:503-535,538-549,920-1004` adds protection, build-floor and decode conditions. The planner also depends on its budget at `Gc/CasGc.cpp:5310-5326`. A namespace can remain in one epoch. An undecodable manifest can remain indefinitely.

For an eligible orphan, `Gc/CasBlobInDegree.cpp:1132-1144` marks the key touched even if the source edge is already absent. That is a real recovery mechanism.

**Fix.** Say that an eligible, readable orphan can cause a later condemnation. List the gating conditions. Remove the unconditional reclamation promise and the unconditional claim that every fallback only retains data. Resolving a hold has a pool-wide consequence.

### 10. Major — FACT — A1, impact tables and code pins, lines 168–172, 195–229, 249–274

**Read-boundary conversion reaches write settlement, and several existing assertions will fail.**

The classification table needs these changes.

| Spec row | Correction |
|---|---|
| 199, 201–202 | An invalid token that produced `CORRUPTED_DATA` remains deterministic. The other three malformed-record codes are absent from `isDeterministicLocalFailure` today. `Backend/CasRequests.cpp:257-261,322-325,660-672` can classify them as store answers and retry them. After conversion their retry and observer behavior changes. |
| 200 | `Backend/CasRequests.cpp:1255-1270` observes a write through `headUnder` or `readUnder`. Resolution and read-modify-write paths can see the new code. The local-fault decision remains appropriate for an invalid token. Distinguish these observations from direct publish and delete calls. |
| 168–169 | `tryMint` returns an empty optional and makes a successful write response ambiguous at `Backend/CasRequests.cpp:1612-1615`. It does not throw `CORRUPTED_DATA` there. The direct emulated write and delete token checks stay separate. |
| 203 | A scheduled nontransient exception clears the leadership hint. Transient errors retain it. A failed manual round can leave it unchanged. See `Gc/CasGcScheduler.cpp:708-716,895-935`. |
| 204 | The new code does not itself force an error log. The original, unlogged `CORRUPTED_DATA` exception can still do so when destroyed at `src/Common/Exception.cpp:312-326`. A manual round does not pass through the scheduled-round error catch. Do not promise either the disappearance or replacement of every forced line. |

The second table also needs these changes.

- Line 212 groups migration with readers using `Report`. Migration constructs the default `Throw` reader at `Tools/CasMigratePool.cpp:492-506`. The exception already propagates there. The extra migration context will be lost.
- Line 214 needs the `replay_failed` qualification from finding 6.
- Line 216 omits a possible change in the result. `Gc/CasGc.cpp:5530-5537,6517-6536` can replace the original corruption with `ABORTED` when state moved.
- Line 218 should say which extra context is lost.
- Line 221 calls `Gc/CasBlobInDegree.cpp:242` decode-only. `view->next` at `:237` can refill from the backend. Its own comment at `:241` says so. The checksum comparison at `:266` is a different case.
- The other listed sites for window failure, fsck classification, ledger confirmation and inspection have the stated direction for an invalid read token. The nine other malformed-record predicate callers need no added catch for the new code.

Additional current test pins include:

| File | Existing expectation |
|---|---|
| `gtest_cas_requests.cpp:2698-2710` | A backend-thrown `CORRUPTED_DATA` survives unchanged. |
| `gtest_cas_part_folder_access.cpp:2073-2081,2365-2366,2430` | Leader and follower see the backend's corruption code. |
| `gtest_cas_owner_stop.cpp:2983-3008` | The failed resolution read reports the original code. |
| `gtest_cas_owner_stop.cpp:3413-3452` | Plain read, observation and raw probe propagate the original `exception_ptr`. Conversion changes the first two. |
| `gtest_cas_format_battery.cpp:47-58` | The `["unknown"]` algorithm array shares a corruption assertion with malformed arrays. Split it out. |

Preserve the identity tests for genuine local faults by using an unaffected deterministic exception. Add separate expectations for translated backend errors. The direct sentinel probe does not take the same conversion path.

For the new error number, `src/Common/ErrorCodes.cpp:696-699,715,723-732` fixes `END` at 1039. A number of 1040 requires changing the bound. A free number below it, such as 1036 in this tree, permits the stated one-line registration.

**Fix.** Correct both tables and the test inventory. For each of the four backend codes, assert the new code, attempt count and observer outcome. A test that merely expects the rebuild to fail can pass on the base, especially for `UNKNOWN_FORMAT_VERSION` or a read that already exhausted its retry budget.

### 11. Major — DESIGN — A1 and A2 tests, lines 270–274, 434–439

**The stream-token injection is impossible at the named boundary.**

`Backend/CasRequests.cpp:1228-1238` returns a `ReadBuffer`. `Backend/CasObjectStorageBackend.cpp:639-668` explains that the stream observes no incarnation. Neither calls `mint`. The adopted-run open at `Gc/CasBlobInDegree.cpp:449-456` goes through this stream.

A `list` entry with no token is also legal at `Backend/CasRequests.cpp:798-803`. It must have a present, malformed value to exercise `mint`.

**Fix.**

- Exercise malformed raw tokens on `read`, `head` and a token-bearing `list` entry.
- Throw a malformed-record exception from `backend->stream` before returning a buffer.
- Throw a separate one from a later `in->next()` at `Backend/CasRequests.cpp:487`.
- Check that neither stream failure becomes a refused shard, triggers the damage reread, or adopts a replacement seal.
- Count `GET`, stream opens and `LIST` as well as `HEAD`, `PUT` and `DELETE` for blob and intent prefixes. The current recording proposal misses prohibited reads.
- Explicitly replace the negative assertion in `gtest_cas_gc_rebuild_round.cpp:464`. The current test demands that a pending row be absent after a rebuild.

The description of unchanged adopted state at lines 257–259 is correct. Keep that correction.

### 12. Major — DESIGN — A2, transition table and input invariants, lines 294–322, 345–352

**The later-round transition table overstates the destructive gate.**

The gate for body deletion is correct. The statement that every transition needs an untouched zero and an unsuppressed round is false.

The actual decisions are at `Gc/CasIntentRules.cpp:28-39,93-159`. Dispatch and job submission are at `Gc/CasBlobInDegree.cpp:721-843,1015-1027`.

| Input | Actual decision |
|---|---|
| Any row with a surviving edge | Drop the row, including during suppression. A pending row can also cause deletion of an old intent when permitted and the observed incarnation differs. |
| Touched zero | Can request `HEAD` before considering suppression. |
| Zero, another incarnation | Recondemn the observed incarnation, including during suppression. Create if the job and create budget allow it. Removal of the old intent waits for permission. |
| `candidate`, absent body | Drop the row, including during suppression. An old unconfirmed intent can become an orphan. |
| `candidate`, usable identity | Create when permitted and budgeted. A touched zero does not prevent this in general. Confirmation determines whether the row becomes pending. |
| `candidate`, no usable identity or no slot | Carry unless an earlier rule applies. |
| `pending`, same token | Delete only on an untouched zero, with destruction allowed and a redelete slot. Carry on a touch. |
| `pending`, absent body | Become `standing` when the destructive and budget gates allow it. Otherwise carry. |
| `pending`, rejected token or missing usable observation | Carry unless an earlier rule applies. |
| `standing`, same token observed | Record an anomaly and retain the row. |
| `standing`, destruction suppressed | Carry after the earlier incarnation and anomaly rules. |
| `standing`, destruction allowed | Delete the intent if the stored identity is usable. Otherwise drop the row without sending that delete. |
| Fresh touched zero without a row | Can create an intent even in a suppressed round. |

`standing` also does not mean that the body was necessarily observed absent and the intent is currently present. A body-delete decision creates the standing row at `Gc/CasBlobInDegree.cpp:829-838`. An orphan nomination can produce it on `Absent` **or** `Other` at `:848-881`. A failed state commit can leave an earlier row after an intent deletion.

The four rebuild inputs are reasonable, with three corrections.

- Suppression is essential. The default is `false` at `Gc/CasBlobInDegree.h:570`.
- A nomination under suppression throws `LOGICAL_ERROR` at `Gc/CasBlobInDegree.cpp:496-497`. It does not mint a row in that combination.
- Adding a hook alone need not cause a request when the rebuild supplies only positive edges. The negative control needs a touched zero, for example a remove delta, and a working hook. To prove that a parent row is not a touch, observe the touch-dependent hook or the decision input. An untouched and a touched row can both be retained when hooks are absent.

**Fix.** Replace the blanket precondition with the specific body-delete gate. Keep a short transition table covering the cases above. State the rebuild's input restrictions independently.

### 13. Major — DESIGN — A2, edge reconstruction and memory, lines 326–343, 354–373

**The proposed one-shard memory bound overlooks the merge outputs. The proof also needs the actual reconstruction invariant.**

`Gc/CasGc.cpp:7291,7304-7317` retains a `RetiredMergeResult` for every shard until the statistics pass at `:7670-7676`.

The merge moves carried rows into `still_retired` at `Gc/CasBlobInDegree.cpp:608` and records spared rows at `:683`. Releasing the reader's input vector alone leaves those copies live across shards.

The new `parent_rows` input must participate in the sorted merge. Today its loop considers prior records, deltas, source retirements and nominations at `Gc/CasBlobInDegree.cpp:1042-1078`. Inserting rows only when a delta or prior edge is encountered loses row-only keys. Feeding the adopted run itself as a prior would retain its old edges.

**Fix.**

- Add the row input to loop termination and minimum-key selection at the zero source ID. Consume it once, without setting `cur_touched`. Retain the existing rebuilt runs as edge priors.
- Fold a final row-only shard even with an empty bucket.
- Compute the summary, row metrics, oldest candidate and nonstanding byte contribution before releasing each final result. Retain the scalar statistics needed later. Preserve the overflow handling at `Gc/CasGc.cpp:1881-1890`.
- Validate the input against the adopted seal's shard count, round and summary. The earlier rebuild flushes have their own empty summaries.
- State the proof obligation as equality of the rebuilt source-edge set with the owner manifests at each retained cursor or recovered chain end. A check of the total owner count alone cannot show this.

The current `planOwnerReads` and iterative flush structure support that proof for well-formed histories. The rejected-run and chain-end exceptions need to remain visible in it.

### 14. Major — DESIGN — A4, queue state table, lines 531–559

**The table misses a loop exit and allows a late request to escape logging.**

The scheduler first checks `exit_if_pool_terminal()` at `Gc/CasGcScheduler.cpp:772-773`. The table lists only `:794-795` and `:823-824`.

The terminal helper calls `mark_loop_exited` at `:737`. The scope guard calls it again at `:730`. Queue admission checks `loop_exited` under the same mutex at `:291-297`.

A separate clear before marking the loop exited can lose a request admitted between the two operations. Avoiding the double invocation by duplicating the cleanup at selected returns is fragile.

Other missing or incorrect rows follow.

| Spec row | Correction |
|---|---|
| 544 | The OR applies to an admitted join. Admission can first reject a nonforced request against readable state or a request on the wrong lease holder at `Gc/CasGcScheduler.cpp:273-288`. Return the effective flag captured under `mutex`. |
| 545 | A3 explicitly permits a restart and new admission between the two STOP signals. The second signal can therefore drop another queued request and must log it once. |
| 545–546 | FORGET can cause the scheduler's own terminal exit through the published intent before the pool callback reaches it. Specify which reason wins. |
| 547 | A direct scheduler test needs a synchronization point after `Running` is published at `:154` and before the injected failure at `:161-178`. Calling the failing `start` and then queuing does not reach this state. |
| 548–553 | A running request and another queued request can coexist. Taking the first request frees the slot at `:837-842`. Document both observable states and which attempt is being logged. |
| 549 | STOP or teardown does not force `Cancelled` in every race. A nontransient error still reports `Failed` at `:560-570`. A stop after the final check at `Gc/CasGc.cpp:7722-7735` can coincide with a successful commit. |
| 550–553 | The distinctions between `NotLeader`, refusal, exception and successful commit are useful. Keep them. |

**Fix.** Close admission and extract the queued request in one mutex operation when marking the loop exited. Make repeated exit calls idempotent. Return a description of a request actually removed and log it outside the lock. Separate the queued state from the active attempt in the tests. Test both a second admission and the terminal self-exit.

### 15. Major — DESIGN — B1, B3, B5, SQL fixture test, lines 578–587, 635–637, 660–670

**The proposed fixture runner cannot execute the named panels as written.**

| Panel | Evidence | Required change |
|---|---|---|
| SQL overview 47 | `dashboards/sql/cas-sql-overview.json:2840-2846,2873-2884` uses the dashboard datasource and panel 5. It has no SQL query of its own. | Run panel 5 and verify panel 47's field selection and value mappings. |
| SQL overview 5 | `cas-sql-overview.json:502-503` groups all selected disks. `statistics_generation IS NOT NULL` is inside `countIf` and `argMaxIf`. A missing disk already makes `sums_unknown` null. | Remove the claim that the source filters such disks away. Define the new aggregate value when one disk lacks statistics. If the result must distinguish non-live disks, add a live-state source. Protect the other tiles sharing this query. |
| SQL overview 48 | `cas-sql-overview.json:2944-2945` returns one `growth_bytes_per_day`. It discards null minutes and needs a range of at least six hours and usable endpoints. | Supply timestamped per-host metric samples in the two endpoint windows. Make the affected minute the only eligible endpoint in one case. Assert a scalar result and a non-null control. |
| SQL GC 44 | `dashboards/sql/cas-sql-gc.json:2857-2858` reads `system.asynchronous_metric_log` twice and `system.metric_log` once. It repeats `$timeSeries`, `$timeFilter`, `$host`, `$disk` and `$interval`. | Provide both metric tables and render all the macros. The rule that every replacement occurs exactly once fails on the existing query. |
| SQL GC 25 and overview 30 | `cas-sql-gc.json:2967-2968` and `cas-sql-overview.json:3837-3838` contain both `query` and `rawQuery`. | Check that the fields remain consistent. Execute the delivered query and check values, generation and age from the selected tuple. |

Panel 5 also needs `$gc_interval_sec`. Panel 48 must preserve missingness through the per-host selection and the disk sum. A `maxIf` with no qualifying observation can yield a default. A `sum` can silently omit a missing value.

**Fix.** Give the runner a small per-panel fixture description with expected source occurrences, macros, result shape and values. Cover an absent series separately from an explicit SQL `NULL`. For history queries include an older complete server, a newer incomplete server, a newer complete control, and a disk with no observations.

The existing policy for peak panels 26 and 27 can stay. Their descriptions need to match their different aggregation semantics.

### 16. Major — DESIGN — B2, generated native rules, lines 591–609, 671–674, 770–772

**The 17-rule census is correct. Selector substitution alone does not preserve the identity of the pool that fires.**

For example, `alerts/cas-alerts-prometheus.yml:136` uses `sum`, `:154` uses `max` with an `absent` join, and `:229` uses `min` with a generation comparison. Their final results lose the input `job` label. The static labels contain severity and generally no pool identifier.

Two generated copies can therefore produce indistinguishable alerts for simultaneous pool failures. A fixture with only one unhealthy pool need not detect that.

The header at `:6-13` allows a job or other cluster selectors. It also distinguishes disk-specific rules from per-server rules. `README.md:97` does not establish a mandatory one-pool-per-job identity for every installation.

`alerts/tests/cas-alerts-scoped.rules.yml:6-17` contains two variants of the same alert name. The second covers the operator exporter. Preserve that test when replacing the hand-maintained native copy.

**Fix.** Keep the selected convention. Generate distinct group names and attach stable pool and, where applicable, disk labels to the resulting alerts. Insert the selector into every vector selector, including nested `absent`, offset expressions and generation subexpressions. State how `up` and instance-level rules obtain the same scope where those rules are copied. See the instance-only aggregations at `:65,74,83`.

Use overlapping instance names, several hosts per pool, and at least one case where two pools fire the same rule at once. Assert the resulting labels and the number of alerts.

The complete 17-rule check is below.

| Native alert | Expression line | Result |
|---|---:|---|
| `CasNoGcLeader` | 136 | Pool-wide |
| `CasGcSchedulerMissing` | 145 | Pool-wide, direct `absent` |
| `CasGcNoFirstSuccess` | 154 | Pool-wide, nested absence |
| `CasGcStoppedEverywhere` | 172 | Pool-wide |
| `CasGcSuccessStale` | 181 | Pool-wide |
| `CasGcRoundSlow` | 199 | Pool-wide |
| `CasPoolMemberMissing` | 229 | Pool-wide |
| `CasMountsFencedByGC` | 238 | Pool-wide, profile event |
| `CasFsckProblem` | 268 | Pool-wide |
| `CasFsckIncomplete` | 277 | Pool-wide |
| `CasPoolBlobSumsUnknown` | 301 | Pool-wide |
| `CasPoolManifestSumsUnknown` | 311 | Pool-wide |
| `CasPoolStatisticsMissing` | 322 | Pool-wide |
| `CasNamespaceBacklogGrowing` | 334 | Pool-wide, includes offset comparison |
| `CasNamespaceRemovalStuck` | 344 | Pool-wide |
| `CasGarbageShareHigh` | 356 | Pool-wide |
| `CasOldestGarbageAgeHigh` | 367 | Pool-wide |

I found no missing global expression in this census. `CasServerDown` at line 220 has its own existing selector.

### 17. Major — DESIGN — B3 and B5, disk and cluster identity, lines 613–637, 644–656, 675–679

**The proposed baseline and the recommended aggregate need a defined set of disks.**

For B3, a scheduler-less disk does omit the leader series. `src/Interpreters/ServerAsynchronousMetrics.cpp:421-433` exports that series only from GC health. `ContentAddressedMetadataStorage.cpp:391-406,435-446` requires a scheduler for the statistics view. `CasDiskMetrics.cpp:140-151,176` supports the generation and live-series claims.

The row at line 630 is incomplete. `holdsMountedPoolIdentity` at `ContentAddressedMetadataStorage.cpp:421-433` excludes terminal identity loss and disappearance. It does not exclude every temporarily non-live pool. A retained statistics head can coexist with `CASDiskIsLive = 0`.

Panel 44 also filters by `$hostname` at `dashboards/prom/cas-prom-overview.json:2845`. A statement about “any server” needs to specify the selected servers. A mixed live/non-live pair needs an aggregation rule.

Existing positive rule fixtures at `alerts/tests/cas-alerts-prometheus.test.yml:1979-2000` and `cas-alerts-operator.test.yml:1975-1995` lack the new live input. Add it there and to the follower control. Otherwise the latter can stay silent for the wrong reason.

The assertion at lines 675–676 is partly wrong. A correctly grouped `unless` against the generation series already suppresses the case where a follower supplies an old generation. The simpler rule fails the live-value and leader conditions. It need not fail the follower case.

For B5, option (a)'s cost of two expressions and descriptions is too low. `README.md:27-32` requires selecting one disk per pool because aliases can expose the same pool statistics. Removing the disk selection can double-count those statistics. The profile event has no disk label, so the duplicate cannot be corrected on the deletion side. A read-only or GC-disabled disk can also supply no generation at all.

The existing SQL query at `cas-sql-gc.json:2857` already returns a single selected-disk aggregate. Option (c)'s description of multiple per-disk lines describes the Prometheus query at `cas-prom-gc.json:1649-1653`, not that SQL result.

**Fix.** Define the host scope, the disk-to-pool uniqueness assumption and the baseline used to detect an entirely missing disk. State how aliases and disabled disks affect the estimate. Add fixtures for an alias, an absent disk, a partial host selection, and a gap in the input to the derivative. Preserve the distinction between stored bytes including the header and reclaimed payload bytes.

For B3, test a stale statistics head on a non-live server, one live and one non-live replica, and a hostname selection that excludes the reporting follower.

### 18. Minor — FACT — A1, hash-algorithm caller table, lines 231–247

**The 13 rows cover the main changes. Several combine callers with different outcomes.**

| Spec row | Verdict |
|---|---|
| 235 | Correct. A removed owner's malformed algorithm reaches `Gc/CasGc.cpp:7499-7509`. |
| 236 | Correct for current owners. Both codes fail the rebuild. |
| 237 | Correct. `Gc/CasGc.cpp:4395-4417` limits the hold catch to intake. `:4487` calls `foldManifestEdges` outside it. |
| 238 | Correct. `Gc/CasOrphanManifestSweep.cpp:968-985` retains the undecodable object under either code. |
| 239 | Correct. `Tools/CasFsck.cpp:1723-1737` abandons the stale-edge check under either code. |
| 240 | Incorrect for fsck. `Tools/CasFsck.cpp:1415-1422` catches the exception from `:1385` and records the namespace unchecked, subject to `:52-58`. The inspection call at `Tools/CasInspect.cpp:570` does propagate it. |
| 241 | Correct for an unknown algorithm. Extending the catch also changes event reporting for other unsupported format errors at `Pool/CasManifestReader.cpp:105-112`. |
| 242 | The proposed catch preserves the algorithm's byte-fetch fallback. It also enables that fallback for all other `UNKNOWN_FORMAT_VERSION` exceptions from `ContentAddressedMetadataStorage.cpp:2590-2601`. |
| 243 | Correct for the writer's own encoding. Add the separate canonical round trip at `Parts/PartFolderAccess.cpp:761-767`. |
| 244 | Correct for `DB::Exception` during conflict decoding at `Gc/CasGc.cpp:2157-2164`. |
| 245 | Incomplete. `Pool/CasPool.cpp:156-161` returns `StayTransient` on an undecodable pool meta object. `:302` is a refresh. The open, admission and migration paths have distinct callers. |
| 246 | Split the `Throw` callers from `Report`. The regular fold and migration already propagate an exception. Fsck and preview can report corrupt runs. Migration also loses the extra message at `Tools/CasMigratePool.cpp:500-506`. |
| 247 | Correct as a requirement for A2. Add the reachable byte-decoder fixture. |

The run-key inspection path at `Tools/CasInspect.cpp:458-465,622-623` is missing. It uses `openSourceEdgeRun` and propagates the decoder exception.

The broader catch in rows 241–242 can also receive an unsupported header at `Formats/CasFormat.cpp:107-111` or an unknown mandatory key at `Formats/CasTextFormat.cpp:337-340`.

**Fix.** Correct the rows and specify the desired treatment of those existing unsupported-format cases. Include them in the relink and manifest-reader fixtures. The algorithm-only change itself can stay.

### 19. Minor — FACT — A3 and C8, visible state and operator instructions, lines 504–507, 520–524, 696

**The visible status and the lease-owner instructions are too definite.**

`Gc/CasGcScheduler.cpp:1020-1041` gives `Running` precedence over `Stopped` while an attempt is in flight. `src/Storages/System/StorageSystemCasGc.cpp:139` exports `gc_stopped_since` only in `Stopped`. The internal timestamp can be set while the SQL column remains null.

The leadership hint can be zero or one before the final join. A restart between the signals does not execute the final clear in `stop()` at `Gc/CasGcScheduler.cpp:215-221`.

`docs/en/operations/system-tables/cas_gc.md:33-37` describes `leader_gc_id` as the owner last observed. It may be empty or stale. `Gc/CasGcScheduler.cpp:690-705` stores the sighting. A previous owner may no longer be reachable. A manual RUN can acquire a free lease or renew its own on a stopped scheduler at `:708-715`. A queued rebuild requires a running scheduler at `:249-256`.

For FORGET, `ContentAddressedMetadataStorage.cpp:1098-1101` already holds `lifecycle_mutex` before entering the protocol. A signal there cannot be followed by a concurrent START inside the same critical section. Moving it before that lock is different.

`Pool/CasPool.cpp:1412-1413` also has an early terminal return. `:1424,1429,1435-1436` establish the intent, fence and GC callback order. Line 1436 is not the end of `forgetDisk`.

**Fix.** Describe internal and SQL status separately. Tell operators to compare recent sightings across members and handle an absent or dead incumbent. Distinguish RUN from REBUILD. Keep the FORGET disposition and give the actual ordering as its rationale.

### 20. Minor — DESIGN — Goals, A2 failure handling and read completeness, lines 17–31, 51–52, 396–412

**The top-level commit guarantee contradicts the A2 exceptions.**

The goals list condemned rows as required evidence and allow exceptions only from A1. A2 permits adopting a replacement after a refused shard. The anti-goal says that a failed run is dropped only after two reads. The absent-run row permits dropping it after one absence and a state check.

A life reconstructed at the chain end is also listed as an exception to retaining unreferenced adopted rows. A2's algorithm still carries those rows when they have no rebuilt edge. The exception concerns lost removal evidence, not the whole population of adopted rows.

A separate limitation concerns read completeness. `Formats/CasTextFormat.cpp:374-391` turns a clean EOF before a terminator into corruption. Fixed-length and chunked HTTP framing detect premature endings at `base/poco/Net/src/HTTPFixedLengthStream.cpp:52-64` and `HTTPChunkedStream.cpp:108-138`. Close-delimited reads remain possible at `HTTPClientSession.cpp:388-394` and `HTTPStream.cpp:52`. `src/IO/ReadBufferFromIStream.cpp:25-44` treats a nonpositive read as EOF.

The whole-object path at `src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp:418-439` and `src/IO/copyData.cpp:95-99` does not by itself prove that every clean short read is detected as a transport failure. A clean short response can therefore reach a materialized decoder. A1's exception conversion cannot classify an exception the backend never raised.

**Fix.** Put all accepted exceptions at the top. Distinguish an absent run from a repeated validation failure. Limit the separation guarantee to failures signalled by the read boundary unless the materialized-read completeness contract is established. Add a clean-short-read fixture for a required ref record and a removed manifest if claiming stronger protection.

### 21. Minor — FACT — A5 and the verification plan, lines 565–572, 658–683, 794–800

**Several facts left for the builder can already be resolved.**

- The two-server rebuild test uses direct RustFS. See `tests/integration/test_cas_cross_table_copy_gc/test.py:82-97` and `configs/storage_conf.xml:12`. The paced-body helper is for a claimed PUT at `tests/integration/helpers/cas_paced_body.py:40-47`. It offers no existing manifest-GET pause for this cluster. State the failpoint plan directly.
- A parked fsck is feasible. `ContentAddressedMetadataStorage.cpp:1238-1241` holds the lifecycle mutex around the operation. `Tools/CasFsck.cpp:143,1187-1188` provides interruption and scan points. A controlled interruption callback or backend list barrier can establish the order. The existing teardown test observes internal live state with a deadline at `gtest_cas_gc_teardown_stop.cpp:545-556`.
- `ci/jobs/functional_tests.py:139-141` invokes the repository-relative query tree. The existing runbook analysis test provides a precedent for reading repository files. Verify the monitoring path in the new test itself and fail clearly if the packaged job lacks it.
- B4's JSON check should select timeseries panels before checking `extrapolate`. Many stat and table targets also contain `true`, intentionally outside B4.

**Fix.** Remove the unresolved proxy alternative. Name the exact synchronization point and release discipline. Specify fixture availability and the type filter in the dashboard test.

### 22. Minor — PROSE — A1, A2, A4 and backlog, lines 50–52, 342–343, 450–454, 735–738

**Several statements confuse a logged attempt, a metric and a successfully reconstructed result.**

`ReplayOwners` currently records phase metrics before its timer is reset at `Gc/CasGc.cpp:7617-7623`. A new final count written only there will be missing from refusal and exception paths. The current phase publishes some facts early at `:7222-7229` specifically to preserve them on failure.

The annotation changes are real. Both native and operator rules contain the old instruction. The expected annotations have 16 native and 12 operator occurrences. Those counts are incidental to the design.

The proposed closure of CAS-547 is supported for the rebuild's prior-seal reader. `Gc/CasGc.cpp:7007-7027` reads outside the decode catch. `:6113-6124` does likewise in the ordinary helper. The separate optimization at `:6601-6620` treats a failure as a reason to perform a full fold. It does not authorize reconstruction from a failed read.

**Fix.** Define whether the new phase metrics are final totals or progress on failure. Publish accordingly. Keep the backlog evidence tied to the exact behavior checked. Move occurrence counts and comment inventories into the implementation checklist.

## Check 1 — Lost-and-restored manifest

### Without a rebuild

I traced the sequence independently.

1. A regular fold processes the last removal of a body. The observed token is usable. The create budget can be exhausted, or a create can finish unconfirmed without leaving an intent. `Gc/CasIntentRules.cpp:73-83`, `Gc/CasBlobIntents.cpp:16-48` and `Gc/CasBlobInDegree.cpp:660-667` permit `candidate(t)` with no intent.
2. The original manifest can already have been reclaimed. The candidate is the remaining durable evidence.
3. A writer stages a new manifest and appends the precommit. See `Pool/CasPartWriteTxn.cpp:795-805,863-960` and the explicit order in `Parts/PartFolderAccess.cpp:505-508`.
4. The writer requires a durable precommit before materializing the blob at `Pool/CasPartWriteTxn.cpp:373-377`. It observes `t` by `HEAD`, reads the corresponding intent, finds none and reuses the body at `:508-534`.
5. Promotion keeps the same manifest. `Pool/CasRefProtocol.cpp:794-810` emits no additional edge for promotion.
6. The build retires. `Gc/CasOrphanManifestSweep.cpp:538-555` recognizes a strictly later epoch or a sufficiently advanced active-build floor.
7. The manifest disappears before the fold reads the precommit. `Gc/CasGc.cpp:4483-4521` skips the absent positive precommit when its build is retired. No edge is staged. No hold is recorded.
8. The manifest can return as soon as the relevant log position has been consumed and the cursor adopted. Its return does not replay the skipped edge.
9. At an untouched zero, a successful intent create makes the candidate pending. `Gc/CasIntentRules.cpp:154-159` and `Gc/CasBlobInDegree.cpp:660-667` implement this transition.
10. A later complete, unsuppressed fold confirms its parent at `Gc/CasGc.cpp:5158-5206`, observes the same incarnation, and admits the redelete. `Gc/CasIntentRules.cpp:140-151` and `Gc/CasBlobInDegree.cpp:829-838` schedule the body delete.
11. `Gc/CasGc.cpp:1355-1366,1947-1973` sends the conditional removal using the observed token. It can succeed. The restored part names a missing body.

`gtest_cas_gc_fold.cpp:483-522` establishes the retired-build skip. It does not exercise writer reuse, promotion, restoration and subsequent body deletion.

### With a rebuild at the current commit

`Gc/CasGc.cpp:7641-7642,7688-7689` gives the rebuilt seal empty condemned summaries and zero condemned counts. In the case above, the original manifest and intent are both absent. The candidate disappears. The body can remain unclaimed indefinitely.

The current rebuild therefore interrupts this particular loss sequence by leaking the body.

### With A2

A rebuild before the new writer can preserve precisely the original candidate. A rebuild whose replay cut misses the new owner has the same result.

If the promoted owner is already above the adopted cursor, the rebuild can check its readable manifest without counting it. See `Gc/CasGc.cpp:6871-6877,7512-7513,7546-7547`. The next regular fold still has to install that edge.

If the committed manifest is already missing when the rebuild checks it, the rebuild refuses at `:7518-7524`. An unfinished precommit above the cursor is left to the next fold at `:6882-6883`. A manifest counted at the rebuilt cut contributes its edge and spares the candidate.

The loss sequence therefore survives A2 in some schedules and is blocked in others.

### Does A2 widen it?

| Question | Ruling |
|---|---|
| Can a pool lose the body without ever rebuilding? | Yes. |
| Does A2 introduce a new condemned-row state? | I found none. The three individual states already exist. |
| Does A2 shorten the minimum `candidate` to `pending` to conditional-delete sequence? | No. An unconfirmed candidate still needs a confirmed create and a later delete decision. |
| Can it cause earlier deletion in an actual schedule? | Yes. It resets the rotating budgets and can postpone installation of an edge that an ordinary fold would have installed. |
| Can more rows become exposed in a particular history? | Yes. Resolving a separate hold can enable pool-wide destruction that regular folds would continue to suppress. |
| Can the rebuilt parent differ from any regular parent reachable from the same unresolved history? | Yes. The combination of resolved coverage and preserved rows in finding 1 is an example. |
| Did I find an additional loss on an acknowledged-object-preserving store with valid history? | No. |

For a valid history, I checked the following boundaries.

- A writer before the retained cursor contributes an owner edge.
- A writer after that cursor has a durable precommit before it can rely on reuse.
- A promoted precommit has no second edge, which makes the readable first edge essential.
- A cross-table copy builds a distinct manifest and precommit before promoting at `Parts/PartFolderAccess.cpp:494-509`.
- A stale body token cannot authorize deletion of a replacement incarnation. The conditional request carries the exact observed token.
- A shard with only rows needs a final flush. An early-flushed edge remains a prior of the final flush at `Gc/CasGc.cpp:7267-7268,7318-7330`.
- A subsequent rebuild must validate the newly adopted rows and use the newly adopted cursor. Repeated rebuilds must not duplicate the rows.
- A competing leader is fenced by the adopted-seal check after lease acquisition at `Gc/CasGc.cpp:7186-7191` and by the conditional state commit at `:7727-7735`.

The original claim should read approximately as follows.

> Regular folds already admit the lost-and-restored-manifest sequence. Carrying rows restores that exposure to rebuilt pools. The rebuild can change which rows progress and when they progress, because it resolves some holds, retains selected cursors and restarts the deletion queues. With valid ref history and continuously readable acknowledged objects, the reconstructed edges and the ordinary conditional-delete protocol protect live owners.

The open owner decision should price that actual behavior.

## Check 2 — Additional citation audit

The ten inherited citations were checked at the requested commit.

| Citation | Result |
|---|---|
| `Gc/CasGc.cpp:1870-1890` | Correct. Counts all condemned rows, excludes standing rows from stored bytes, and handles overflow. |
| `Gc/CasGc.cpp:5166-5206` | Correct for parent confirmation of a destructive round with pending or standing summaries. It does not require that probe for a candidate-only parent. |
| `Gc/CasGc.cpp:4222` | Correct resolver call. The fold also consumes absent-probe counts, detail, the next key and transition at `:4226-4239`. It can ignore the new cause field. |
| `Gc/CasOrphanManifestSweep.cpp:322` | Correct resolver call. Terminal requires an unchanged checkpoint at `:327-332`. A hold leaves protection unfinished at `:334-340`. |
| `Gc/CasBlobIntents.cpp:16-48` | Correct for confirmed and unconfirmed creates. An unconfirmed operation can have landed. |
| `Gc/CasBlobInDegree.cpp:848-881` | Correct orphan adoption site. `Same` produces a candidate. `Absent` and `Other` produce standing rows. |
| `Pool/CasPool.cpp:1436` | Correct callback invocation. Incorrect as the end of `forgetDisk`. |
| `Formats/CasFormat.cpp:107-111` | Correct unsupported-format behavior. |
| `Formats/CasTextFormat.cpp:338` | Correct mandatory-key behavior. |
| `gtest_cas_wire_vocab.cpp:328` | Correctly excluded from the algorithm change. This assertion concerns the persisted token dialect. |

The outstanding code questions in the ledger have the following results.

| Question | Result |
|---|---|
| GCS exception propagation | `src/IO/S3/GCSConditionalDialect.cpp:238-248` throws the stated code. `src/IO/S3/PocoHTTPClient.cpp:805-826,912-922` applies the dialect adaptation and rethrows `DB::Exception`. `src/IO/ReadBufferFromS3.cpp:255-258` can rethrow it after the retry decision. `Backend/CasObjectStorageBackend.cpp:602-612` preserves non-absence exceptions. The source supports the proposed boundary. A fixture is still needed for the full client path. |
| Early stream or materialized EOF | Some transport paths detect it. I found no universal proof that every short object raises an exception. See finding 20. |
| Scope of regular-fold manifest decode | Verified. `Gc/CasGc.cpp:4395-4417,4487` leaves the manifest decode outside the intake catch. |
| Scheduler and planning catches | `Gc/CasGcScheduler.cpp:259-270` reads before the decode catch. `Gc/CasGc.cpp:3052-3067,4038-4049` decode already acquired objects. |
| Disk without scheduler | Verified. No GC leader or statistics generation series. `CASDiskIsLive` remains a separate disk metric. |
| Reclamation of skipped removals | Conditional. A later eligible orphan retirement supplies a touch. There is no unconditional eventual-reclamation guarantee. |
| Rebuilt edge exactness | Supports the intended invariant under valid history and reliable reads. The proof needs the qualifications in findings 1 and 13. |
| SQL overview panel 47 | Verified shared datasource and existing null behavior. See finding 15. |
| Stateless job source tree | Repository-relative execution confirmed. Actual job packaging was not executed. |
| Two-server proxy | Direct RustFS confirmed. |
| Fsck parking | Feasible through a controlled callback or backend barrier. |
| Expected alert annotations | Confirmed 12 operator and 16 native expected occurrences. |
| Other seal reads relevant to CAS-547 | The ordinary helper reads outside its decode. The fallback in the optimization forces a fold. I found no second rebuild prior-seal catch with the alleged behavior. |

## Check 3 — Ledger honesty

I checked every first-round major and blocker, including the rows marked as an owner decision, already true, accepted in part or rejected. I also sampled more than 30 rows marked `accepted`.

“Partial” below means that the design contains the requested text or mechanism but retains a material error. “Open” means the disposition correctly leaves a policy choice to the owner.

### Major and blocker findings

| Ledger item | Disposition audit |
|---|---|
| O-1 | Partial. The read boundary covers the GCS path. Preserve the query's stored exception. |
| O-2 | Partial. The deterministic classifier is included. The write-observation, retry and logging impacts remain wrong. |
| O-3 | Partial. The scope is narrowed correctly. The pool-meta pin and broader catches remain. |
| O-4 | Partial. All five explicit walk failures appear. The recovery census and retry proof are incomplete. |
| O-5 | Correct. The design now gives a final flush to a row-bearing shard with an empty final bucket. |
| O-14 | Partial. The 17-rule census is complete. Generated alert identity is missing. |
| O-15 | Partial. The existing rule and leader prerequisite are retained. The non-live state and fixtures need correction. |
| O-19 | Correct. C2 is dropped with the existing guarantee preserved. |
| O-22 | Largely correct. The backlog separates several remaining tasks. The closure evidence for CAS-649 still depends on the corrected consumer behavior. |
| X-1 | Open. The two forms are described. The cost of the current form overpromises reclamation and understates hold resolution. |
| X-1a | Partial. The retry column is present. It still conflates fixed evidence with the next attempt. |
| X-1b | Open. The overload of `FORCE` is explicitly identified. |
| X-2 | Partial. The recovered-base failures and several cursor successes are absent. |
| X-2a | Correct. The removed-precommit absence is skipped. |
| X-2b | Partial. The zero and same-epoch paths appear. Several `Key` successes and counting outcomes remain implicit. |
| X-3 | Partial. Boundary conversion is present. Query-cause preservation and clean-short-read evidence remain unresolved. |
| X-3a | Correct. `algoFromByte` is covered separately. |
| X-3b | Partial. A second read is specified. The two-attempt result matrix is incomplete. |
| X-3c | Partial. Other malformed codes are distinguished. The design still leaves the actual decoder census to the plan. |
| X-3d | Correct. Statistics and discarded read-ahead are outside the reconstruction guarantee. |
| X-3e | Partial. The main newer-format paths fail. The checkpoint code is reclassified and the two new catches have collateral effects. |
| X-4 | Partial. The impact inventory is much larger. Several entries and existing test pins are wrong. |
| X-4a | Partial. The planned coverage is substantial. The stream-token test cannot run and some failure-only expectations pass at the base. |
| X-5 | Partial. The enum scope and frequency claim are corrected. The consumer table remains inaccurate. |
| X-5a | Correct. The regular fold propagates a manifest decode exception. |
| X-5b | Partial. The dialect and placement exclusions are right. `gtest_cas_format_battery.cpp:57-58` is still affected. |
| X-6 | Incorrect as a complete disposition. The base sequence is real. Earlier deletion and changed reachability remain possible. |
| X-6a | The rejection's reason is incomplete. See the rejection audit below. |
| X-7 | Partial. The state definitions improved. The regular-round transition table remains too strong. |
| X-8 | Partial. The chosen reader can be used after changes. Its present callback and absence contract do not implement the proposal. |
| X-8a | Open. The planned-versus-repair distinction is correctly visible. |
| X-9 | Partial. The state-token assertion and `head`-only backend problem are corrected. The stream injection and request census remain wrong. |
| X-10 | Partial. The second signal fixes the original single-START case. A second restart can recreate the wait. |
| X-11 | Correct disposition. The FORGET reorder was removed. Its explanation needs the actual lock placement. |
| X-12 | Partial. `NotLeader` and the queued status are covered. The first terminal exit, late admission and concurrent queue remain. |
| X-13 | Partial. The SQL peak exceptions and panel 48 are identified. The aggregate fixture and native output labels remain. |
| X-14 | Partial. Panel 44 and the existing alert are targeted. The SQL source and non-live states remain wrong. |
| X-15 | Partial. The choices and SQL sibling are present. Option (a)'s cost and option (c)'s SQL behavior are incomplete. |
| X-16 | Correct. C2 is dropped. |

### Additional accepted sample

This table records 38 additional rows marked `accepted`. The grouping indicates the exact items checked.

| Ledger items | Result |
|---|---|
| O-6 | Partial. Reading one shard at a time leaves the retained merge outputs unaccounted for. |
| O-7 | Partial. Ordering and state movement are specified. The stream injection is impossible. |
| O-8 | Partial. `FORCE`, newly deletable candidates and sweep restarts are explicit. The rotating budgets and earlier deletion remain. |
| O-10 | Partial. The start/join proof is included and correct for one restart. |
| O-11 | Partial. Deadlines, releases and the second REBUILD pin are present. The restart harness still needs a deterministic handoff. |
| O-12 | Partial. The visible timestamp and leadership description are wrong. |
| O-13 | Partial. The requested cases are listed, but the table misses important interleavings. |
| O-16 | Partial. The choice is exposed. The all-disk estimate needs a pool-identity assumption. |
| O-17 | Partial. The source of the nullable column list is specified. The SQL substitutions are insufficient. |
| O-18 | Partial. The comparison inventory is present. The refill and migration classifications need correction. |
| O-21 | Partial. The sibling messages are listed. The instruction about last-seen ownership is unsafe as written. |
| O-N2 | Incorrect. The second stack-depth source is unreachable with the current JSON setting. |
| O-4a | Correct. A2 orders itself after A1's error and algorithm changes. |
| O-4b | Partial. Existing row loss is narrowed. The anti-goal and absence rule still disagree. |
| O-4e | Partial. The goals still omit the refused-run exception and overstate the stable-absence argument. |
| O-4f | Partial. The base interleavings are corrected. The restart proof is incomplete. |
| O-5b | Correct for the listed direct publish and payload sites. Write settlement requires separate treatment. |
| O-5c | Correct disposition. FORGET remains unchanged. |
| O-6.1 | Correct. The fsck fixture calls for an invalid incarnation. |
| O-6.2 | Partial. The named read kinds include a nonexistent stream token. |
| O-6.3 | Correct. The bad-cursor test is identified as a pin. |
| O-6.4 | Correct. The rebuilt pending and standing rows are asserted before reclamation. |
| O-6.5 | Partial. The distinguishing stream failure is needed. The named `mint` injection cannot supply it. |
| O-6.6 | Correct. The exact-budget early-flush case now distinguishes the bug. |
| O-6.8 | Correct. The second REBUILD test is a base pin. |
| O-6.9 | Correct for the deadline and unconditional-release requirement. |
| O-6.10 | Partial. The state matrix is broader. It needs actual non-live and follower controls. |
| O-6.11 | Partial. All 17 rules are covered in principle. Simultaneous failures and output labels are absent. |
| O-6.12 | Correct. The stateless test is described as a schema pin. |
| X-18a | Partial. The goals still need the precise exceptions in finding 20. |
| X-18b | Correct. B3 changes an existing panel. |
| X-18c | Correct. Process death is explicitly excluded. |
| X-18d | Correct. The nine other production predicate callers are accounted for. |
| X-18f | Correct. CAS-637 remains open. |
| X-18g | Correct. The prior SQL-command decision is preserved as an owner question. |
| X-T4 | Correct. The random history must actually reach the candidate state and exclude it from `may_stay`. |
| X-T5 | Correct. Determinism includes carried rows and an empty final bucket. |
| X-D12 | Correct for listed-only rows and sweep cursors. The separate work-budget cursors need additional wording. |

Several other partially accepted entries deserve mention. X-T1 still needs a precise injection after recovery. X-T2 correctly keeps both a raw-token and a backend-exception case, but the checkpoint movement must be made observable. X-T10 would benefit from overlapping instance labels. X-T20's reduced scope is reasonable if the guarantee is restricted to the panels actually changed.

### All six rejected findings

| Ledger item | Ruling |
|---|---|
| O-4d | Sound. Narrowing the change to blob hash algorithms removes the proposed ref-log enum change. The held-namespace objection loses its premise. |
| X-6a | Partly unsound. A test asserting that loss is expected would indeed preserve a bad outcome. A regression test can instead assert readability in a control where the manifest remains available, or compare hold and timing behavior between schedules. The known-bad restoration case can be recorded as a reproducer for CAS-648/CAS-634. Its existence does not justify omitting every differential test. |
| X-C4 | Sound as a scope disposition. The owner has specified a separate commit. No further design change is needed on that question. |
| X-T18 | Reasonable. Existing runbook analysis is consistent with the surrounding documentation checks. It establishes query validity only. Do not describe it as a numerical correctness test. |
| X-S1 | Sound as an owner decision. The unconditional split is not established by the first-round disagreement. The design does have its own explicit A2 separation condition, now met by finding 1. |
| X-S3 | Sound. A warning and count would expose the leak without reclaiming the otherwise unidentifiable candidate. The selected carry mechanism addresses the defect. |

The ledger accurately records many edits. Its main weakness is treating the presence of a new paragraph or table as proof that the original concern has been resolved.

## Check 4 — Other contradictions and tests that can pass without the fix

The individual findings above identify the design errors. The following are the most important test predictions to correct before implementation.

| Proposed test | Why it can pass or fail for the wrong reason | Better assertion |
|---|---|---|
| A1 invalid read during replay | Recovery can already fail before the fallback walk. | Prove which read was injected and that recovery had succeeded. |
| A1 malformed backend code | Some of the four codes already cause retries or round failure. | Assert translated code, exact attempt count, classification and adopted state. |
| A1 stored query cause | Text equality survives a replacement exception. | Compare exception identity and code. |
| A1 newer epoch head | A same-epoch snapshot avoids the head read. | Require distinct epochs and observe the exact head key. |
| A2 no body or intent request | Counting only `HEAD`, `PUT` and `DELETE` misses a prohibited read. | Record all request verbs and the relevant prefixes. |
| A2 absent run with moved state | A final state-CAS conflict can fail the round anyway. | Require the absence probe and the specific state-moved verdict before adoption. |
| A2 interrupted run | A reader can accidentally retain the partial first attempt and still carry some rows. | Compare the entire sorted row set and summary with the valid second input. |
| A2 referenced or replaced body | The base drops every row and can therefore keep the body. | Check the first rebuilt seal, the row decision and the later conditional request. |
| A3 restart between signals | The scheduler may never be restarted in the intended window. | Force the restart, observe the second admission and establish the waiting locks. |
| A4 queued request on failed start | The failure can precede admission. | Hold startup after publishing `Running`, then enqueue and release into failure. |
| B1 panel 48 | A short range or absent endpoint yields `NULL` before the fix. | Use a valid long range and a complete control with an expected numeric value. |
| B2 one unhealthy pool | The rule can fire with no pool identity. | Require distinct labels for simultaneous same-name alerts. |
| B3 follower or disabled disk | Missing live input alone can keep the rule silent. | Populate every prerequisite except the one under test. |
| B5 subset selection | Identical values can hide incorrect grouping. | Use unequal disk slopes, a deletion on only one disk and a known aggregate. |

### Coverage of the original review comments

| PR | Comment | Spec item | Verdict |
|---|---|---|---|
| 3122 | Two missing runbook query scenarios | C5 | Covered. Analysis-only test is appropriately limited. |
| 3122 | Limits of `system.cas_log` | Disposition | Covered by the existing documentation. |
| 3122 | Removed columns | Disposition | Addressed in the supplied fact base. |
| 3122 | Double disk traversal and regression PR ordering | Dispositions | Accounted for. External merge state was outside this review. |
| 3133 | Aggregation across pools | B2 and disposition | Native expressions accounted for. Generated alert identity needs work. |
| 3144 | Rebuild fallback and error classification | A1 | Partial. Findings 2 and 5–11. |
| 3144 | Lost condemned rows | A2 | Correct direction. Findings 1, 3, 12 and 13. |
| 3144 | STOP and rebuild queue | A3–A4 | Partial. Findings 4 and 14. |
| 3144 | SQL nullable values and Prometheus grouping | B1–B2 | Partial. Findings 15–16. |
| 3144 | Small optimization, integration synchronization and operator guidance | A5, C8 | Covered with corrections in findings 19 and 21. |
| 3165 | Single-attempt 404 behavior | C1 | Covered as a test gap. The fixture must establish that the cloned profile was actually used. |
| 3165 | PR text | Disposition | Covered. |
| 3166 | Missing statistics and extrapolated gaps | B3–B4 | Partial for B3. B4 has a suitable structural check. |
| 3174 | First-attempt retry behavior | C2 | Correctly retained. |
| 3174 | Assertion matching printed trace data | C3 | Covered. Preserve a record containing the misleading text in the test. |
| 3174 | Connection description | Disposition | Covered. |
| 3174 | Timing-based merge, mutation and move controls | C4 | Covered by the separate commit and release discipline. |

## Check 5 — Size and scope

The document can be shorter without dropping the decisions or the project's required evidence.

### Keep in the design

1. The error attribution boundary and the exceptional treatment of stored query causes.
2. The recovery and fallback outcomes, including the evidence required before committing.
3. The adopted-row algorithm, typed failure outcomes, actual destructive gate and safety argument.
4. The STOP ordering and queue state transitions.
5. The monitoring identity and missing-data contracts.
6. The distinguishing tests for those contracts.
7. The unresolved owner choices and their actual costs.

The project's rules require cause tables, status tables and fixture coverage. Removing them wholesale would recreate first-round problems.

### Move out of the main text

| Material | Destination |
|---|---|
| Full decoder and comparison inventories, lines 195–255 | A pinned audit appendix. Keep changed behavior and the consequential exceptions in A1. |
| Complete regular-round transition implementation | `ITEM2.md` or an audit appendix. Keep the cases that determine the rebuild's inputs and safety. |
| Exact documentation occurrences, annotation counts and code-comment counts, lines 448–454 | Implementation checklist. |
| Long lists of existing correct panels and unchanged sites | Monitoring audit appendix. |
| The exhaustive list of rule names | Generated-rule manifest or appendix, checked against the source. Keep the selector and output-label contract in B2. |
| Previously considered approaches already disposed of by explicit rulings, lines 711–727 | Ledger. Retain the tradeoffs still affecting an owner decision. |
| Existing PR descriptions and completed review comments, lines 698–709 | Coverage ledger. |
| Backlog descriptions and proposed closure evidence, lines 729–742 | Backlog cross-reference. Keep dependencies that affect this design. |
| Repeated recommendations in the decision list | State each decision once and link to it from the affected section. |
| Numerical implementation-size estimates | Planning document, after the reader and scheduler mechanisms are settled. |

An approximately 400–500-line main design with a separate evidence appendix is realistic. The code census can remain exhaustive without occupying the main decision narrative.

### Items without a demonstrated user-facing defect

- **A5's `std::move(owners_at_cursor)`.** A local efficiency improvement. It can leave the correctness series.
- **A5's overlap-test rewrite.** Improves test reliability. It has no demonstrated runtime defect. Keep it with test maintenance if the synchronization mechanism is worth adding.
- **C1.** A coverage gap until the new variant demonstrates a product failure.
- **C3.** A test assertion improvement.
- **C4.** A test reliability change. Its decided separate commit is appropriate.
- **C6's test labels and historical comments.** Useful corrections, but separable from the runtime fixes. Keep documentation that would otherwise instruct users incorrectly.
- **Backlog closure proposals and merged-PR wording.** Administrative work.
- **A broad dashboard lint over untouched targets.** Useful prevention, but the fixtures of the changed queries carry the immediate correctness evidence.
- **Unrelated code-comment inventories and general cleanup.** Move to the checklist.

B4 can affect what an operator sees during gaps, so it has a plausible user-facing effect. It is independently reviewable. The SQL null selection, native pool scoping, missing-statistics indication and garbage-arrival estimate all have user-visible outcomes.

The decided C2 disposition needs only a ledger entry. It requires no implementation work.

## What I could not verify

- I did not run builds, unit tests, integration tests, stateless tests, a server, Grafana or `promtool`. All test predictions are source-based.
- I did not reproduce the loss sequence or the two timing differences against a live backend.
- I did not establish a universal guarantee against clean premature EOF across every SDK, transport and emulated backend.
- The GCS source path preserves an exception in the inspected layers. I did not exercise the complete SDK and client configuration.
- I did not verify packaged CI filesystem contents by running a job.
- I did not establish the proposed product or test line estimates.
- I did not independently verify external merge states, future branch contents or the complete current backlog acceptance criteria.
- A2 has no implementation at the pinned commit. Its final merge ordering, bounded memory, error handling and statistics can only be verified once implemented.
- The conforming-store safety result is a code trace over the examined histories. It is not a formal proof for arbitrary internally inconsistent, well-formed stored histories.

No files were changed. No builds, tests, servers, commits, pushes or GitHub posts were made.

## 12-line summary

1. **Verdict — rework.**
2. The lost-and-restored-manifest sequence exists without a rebuild.
3. A2 can accelerate deletion by restarting the rotating budgets.
4. A2 can expose more rows by resolving a hold that suppresses regular deletion.
5. I found no new loss on reliable storage with valid ref history.
6. A1 must preserve stored query exceptions and correct its recovery and retry tables.
7. The proposed stream-token injection is impossible, and several existing code pins are missing.
8. A2 needs explicit cancellation, typed refusal handling and bounded merge-result retention.
9. A3 fixes the first START race but permits a second unbounded wait chain.
10. A4 misses a terminal exit and needs atomic queue closure.
11. All 17 native rules are accounted for, but alert identity and dashboard fixtures need correction.
12. The ledger records real progress. Move repeated evidence and completed dispositions into an appendix.
