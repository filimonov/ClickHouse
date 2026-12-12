**Verdict: NOT READY.** The plan covers the intended behavior, but it does not yet support its promise of a green tree after every task.

References below are line numbers in the [plan](/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/plans/2026-12-12-cas-writer-admission-across-remount.md). This was a read-only review against the binding spec and code at `e33792c213b1`; no builds or tests were run.

**Critical**

1. **L277–291, Task 8: the append-attempt migration omits a direct consumer.**  
   `RefAppendAttempt` gains a non-default-constructible, non-assignable `MountIncarnation`. That necessarily affects `prepareRefChunk` and `PreparedRefChunk`. However, `gtest_cas_ref_chunk_preparation.cpp` is never assigned to any task. Its helper passes an integer generation to `prepareRefChunk`, and `PreparedAttemptIsCompleteBeforeAnyDurableEffect` directly checks `prepared_attempt.admitted_fence_generation`.

   Following the listed files leaves the tree uncompilable when that field disappears. Keeping an integer-to-origin bridge would violate the spec.

   **Smallest fix:** add this file to Task 8; specify the new `prepareRefChunk` signature and construction strategy, and migrate its canonical-byte, backlink, base-ID and complete-attempt assertions together. Obtain any required origin from a real fixture pool, never counters. Preserve the helper’s backend-free computation.

**Important**

2. **L353–390, Tasks 12–13: earlier admission checks invalidate existing uncertainty fixtures before their assigned migration.**  
   Task 12 makes `requireAlive` validate the saved admission. Existing `gtest_cas_ref_writer.cpp` cases set the deadline to `100` using the real boot clock, then expect `precommitAdd` to record `Uncertain`. Examples include `SupersededBuildWithUncertainPrecommitKeepsItsBody` and `CleanupDutyOfAnUnbornNamespaceBirthsNothing`.

   The new entry check refuses before recording that intent. Task 12 excludes this test file; the relevant migrations arrive later. Its full `CAS*` gate therefore cannot reliably remain green.

   **Smallest fix:** migrate these fixtures in Task 12. Use a controlled clock with a still-current but insufficient reservation window, or inject failure after intent recording. Preserve the uncertainty, retained-body, duty and floor assertions.

3. **L65, L122–131, L1081, L1156–1163: the isolated implementer’s input is not fully defined.**  
   Task 49 requires “the complete facade contracts of Tasks 20–23 and 32”; Task 53 requires “the other mandatory-origin … APIs above” and completion checks below. Commands also depend on shared shell definitions. Under the stated execution model, those references are insufficient unless the controller expands them into the task’s actual input.

   L131 recognizes this need, but “relevant interface blocks” leaves the required contents to interpretation.

   **Smallest fix:** define a mandatory dispatch packet: expanded file paths, shared constraints and adapter rules, complete consumed/produced contracts, gate definitions, exact test filters, and task-specific preservation requirements. Review that packet before dispatch. Include the missing-origin and death-test conventions explicitly.

4. **L1148–1166 and L1239–1257: Task 53 is too large and unbounded for one implementation run.**  
   It combines final adapter removal, remaining fixture conversion, a forward/reverse audit of all 66 rows, benchmark validation, acceptance reconciliation and the entire completion matrix. Its restricted file list cannot accommodate arbitrary remaining callers discovered by that audit. Discovering omissions only here also defeats the earlier tasks’ buildability promise.

   **Smallest fix:** separate:
   
   - Mechanical closure of enumerated remaining callers and adapters.
   - Contract/authority audit, model-evidence review and regression-name reconciliation.
   - Final validation and whole-branch review.

   Move each discovered caller migration into the task that first changes its contract. Do not leave “all remaining callers” as Task 53’s implementation scope.

5. **L24–25, L83–119, L1254–1256: the required matrix has no concrete execution route.**  
   The provided runner supports the existing release, ASan + UBSan and Fast directories. The plan simultaneously preserves those configurations, permits only those local directories, and requires debug, TSan, tests without S3, and a benchmark-enabled build. “Require matching matrix jobs” supplies neither commands nor identified jobs. The CAS regression job is also required without a specified way to obtain a result for the final revision under the no-publication constraint.

   **Smallest fix:** identify the configuration, command/job, execution location and owner for every matrix cell, including the benchmark compile and regression job. Provide an authorized route for missing configurations before implementation starts. Keep unavailable evidence outstanding, as L1239 correctly requires.

**Minor**

6. **L1018–1108, Tasks 46, 48 and part of 50: mechanical fixture migration is dressed as new product behavior.**  
   Tasks 46 and 48 chiefly repair simulated writers’ use of APIs already implemented earlier. Requiring newly invented red-first tests of those fixture helpers adds maintenance cost without necessarily proving another production invariant.

   **Smallest fix:** fold their mechanical conversions into the corresponding API-closure tasks. Retain any useful production-boundary regression there. Task 50’s real GC teardown test belongs with the GC authority task; its fixture conversions can accompany it.

7. **L25, L118 and L658–662: the staging regression falls outside the normal gates.**  
   `ContentAddressedTransaction.StagingEpochMatchesAdmissionGeneration` is excluded by `CAS*`. Task 27 says to run it explicitly, but its shown focused command omits it. Phase ASan gates omit it too, despite changes to its capture and staging paths.

   **Smallest fix:** include its exact name in the affected focused and phase filters, especially Tasks 1, 3 and 27. Make the command enforce the prose requirement.

8. **L23 and L30: the branch instruction conflicts with the supplied repository instruction.**  
   The plan mandates using the existing branch; `AGENTS.md` requires a new branch for each task.

   **Smallest fix:** create a fresh implementation branch from the pinned revision while preserving the existing 44 commits. Keep subsequent implementation commits on that branch.

**Coverage and proportion**

- I found **no wholly unowned inventory row among 1–66**, required public signature, forced-order category, operator outcome or backlog boundary. Rows 48–66 are substantially preservation/audit work assigned to the later authority tasks.
- The principal coverage omission is the internal prepared-chunk transition above. Earlier fixture migrations and executable matrix coverage also need explicit ownership.
- Hooks, barriers, release-before-join ordering, positive controls and `CAS_EXPECT_DEATH` requirements are appropriately specified. Existing branch regressions are explicitly protected; fix their setup when refusal moves earlier rather than weakening their safety assertions.
- I found no definite instruction to remove an existing safety check before its replacement. The demonstrated intermediate-state problems are compilation and regression migration.
- The plan is **mostly behavioral planning, rather than a code transcript**. Keep the queue-claim, uncertainty, late-application and install rules. Trim repeated commit/review boilerplate, duplicated signature blocks through a dispatchable contract appendix, and fixture-only TDD ceremony. Task 15 would also benefit from separating abandon/body-retention behavior from destructor duty handoff and allocation-failure coverage.
