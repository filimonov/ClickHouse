---
id: CAS-177
title: Handle cleanup failures after a durable CAS repoint
status: Done
assignee:
  - '@filimonov'
created_date: '2026-09-16'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:medium'
  - 'area:write-path'
  - 'area:upstream'
  - 'complexity:medium'
  - 'risk:medium'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:issue'
  - 'upstream:fixed-master'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
milestone: m-8
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2396'
  - 'https://github.com/Altinity/ClickHouse/issues/2344'
  - src/Interpreters/MergeTreeTransaction.cpp
  - R/ContentAddressedTransaction.cpp
  - 'https://github.com/ClickHouse/ClickHouse/pull/123134'
documentation:
  - >-
    docs/superpowers/specs/2026-09-16-transaction-metadata-store-best-effort-design.md
priority: medium
type: bug
ordinal: 234000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A cleanup failure can make a committed update appear to fail.

**Example.** A transient refusal after a durable repoint can throw during `abandon`.

**Goal.** Keep the durable outcome and report cleanup failures without misreporting the commit.

**Details.**
- Correction: PR #2396 merged as `a782c4c589a`; `retryMetadataStore` is present in `src/Interpreters/MergeTreeTransaction.cpp:57,372-378`. The historical point fix is not present on the checked line: `ContentAddressedTransaction.cpp:612-619` records the repoint and still calls throwing `abandon`. The 2026-11-22 freeze drops the 26.6 cleanup port. The upstream retry port is merged; the CAS-specific regression remains needed. `CAS-15` overlaps the cleanup surface.
- Historical record, as originally reported; current corrections are above:

`MergeTreeTransaction::afterCommit` and `rollback` are `noexcept` and write `txn_version.txt` into committed parts; on a CAS disk that is a transaction over a live ref with six throwing steps.
Observed: PR #2300 CI, ASan cas-s3, "Terminate called" on `COMMIT` in `01169_old_alter_partition_isolation_stress` after a routine "append lane not Ready" refusal.
Point fix on cas-gc-rebuild only: `ContentAddressedTransaction::abandonBuildBestEffort` (`fb035142262`, tests `CASCommitRollback.AbandonRefused*DoesNotFailCommit`).
antalya-26.6 lacks it: its `publishStaging` still calls a throwing `st.build->abandon()` after the repoint (`R/ContentAddressedTransaction.cpp:413` at `0dbbd797792`).
Class fix: PR #2396 (open, base antalya-26.6) retries the six metadata writes in one helper for up to 60 s and rethrows on exhaustion or shutdown. Closes #2344.
Rejected: catching at each CAS throw point (hides a lost durable write) and retrying under the lease (turns the abort into a minutes-long `COMMIT`).
The CAS-side surface reduction (one repoint instead of a scratch build) lives in `CAS-15`.

Provenance: BACKLOG/ref-protocol.md#cas-txn-commit-inside-noexcept-aftercommit. Verified 2026-09-26 against b1c34d03479 (point fix fb035142262 is an ancestor) and 0dbbd797792 (point fix absent); PR #2396 state OPEN via gh.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Verify merged PR #2396 and its failpoint test `05053_transaction_metadata_store_retry`.
- [ ] #2 On 26.8, contain cleanup-only `abandon` failures after a durable repoint and surface them in the log.
- [ ] #3 Force a transient CAS refusal during `COMMIT`. Verify the server runs and the transaction is visible.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-09-30 upstream forward-port opened: https://github.com/ClickHouse/ClickHouse/pull/123134 (branch filimonov/fix/transaction-metadata-write-retry = 246746d8732 over upstream/master cce42c6bde0; one commit, no fork wording). Upstream differences: rollback swallows errors since #117822 (RollbackResult::Failed), so the termination is only in afterCommit there; test renamed 05315; red-first proven by rebuilding without the retry (server terminates via afterCommit). Upstream history: #99494 (catch-all, rejected: lost CSN write blocks log cleanup), #84084 / #92141 (the Append trigger), #115501 open.

2026-11-07 audit: https://github.com/Altinity/ClickHouse/pull/2396 merged as a782c4c589a (antalya-26.6, 2026-10-05). Stays In Progress for the upstream port https://github.com/ClickHouse/ClickHouse/pull/123134 (open).

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC1: `MergeTreeTransaction.cpp:57,372-375` `retryMetadataStore`; test `05053_transaction_metadata_store_retry.sh` (tag `no-object-storage`, so no CAS run). AC2: post-repoint `abandon` is caught and logged, `ContentAddressedTransaction.cpp:838-850` (PR 3053, `2023c1ddba78`). Left: AC3: no test forces a transient CAS refusal during `COMMIT`; none for the contained abandon. Priority critical -> medium: the main defect is fixed or has a workaround.

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (6ae8fc3fd9a1, dfcedd11af43). Test `06190_cas_transaction_commit_metadata_retry`: the retried write reaches the manifest and the rows stay visible. Criterion 3 in part: the failure is injected above the disk, the disk itself refuses nothing. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: cas-pr1 (26.8 base) has retryMetadataStore in src/Interpreters/MergeTreeTransaction.cpp:56,354-372 and tests/queries/0_stateless/05053_transaction_metadata_store_retry.sh; Altinity PR 2396 merged as a782c4c589a (26.6, per task notes, not an ancestor of the checked 26.8 branch); upstream PR 123134 is merged. Changes: upstream reference added. Pointers stale: R/ContentAddressedTransaction.cpp:413 (26.6 line). Would settle it: AC2 concerns antalya-26.6's publishStaging abandon call and AC3's forced-refusal run; both live on the 26.6 branch and cannot be verified from the 26.8 worktree. Status In Progress is stale: the upst…. Upstream: fixed-master (https://github.com/ClickHouse/ClickHouse/pull/123134); already here.
---

author: deep-grooming-20261122
created: 2026-11-22 00:56
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the callback retry shipped, but the throwing post-repoint cleanup survives in both release lines and the cited test excludes object storage.
Size: M (unchanged). Estimate: 14–18 h.
Assessment: size M, estimate 14–18 h (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: rewrite the task: Record the merged retry as delivered and track the post-repoint cleanup and the CAS-disk commit regression explicitly.
Finding: Retry shipped, but post-repoint abandon still throws on 26.6 and 26.8. The stateless test excludes CAS.
Remaining work: Port the narrow post-repoint behavior if both lines remain in scope. Contain a cleanup-only refusal after the durable outcome is captured, surface it in the log, and preserve the precommit body and owner for normal GC recovery if append fails. Keep pre-publication errors propagating and preserve exact ref ownership checks.
Links: #2396 delivered the callback retry. CAS-15 overlaps and would remove the scratch cleanup for the single-file case, but does not replace the callback retry. No hard prerequisite.
Owner questions: 1. Should the targeted cleanup fix ship on both 26.6 and 26.8, or should 26.8 get its coverage and cleanup through CAS-15 while 26.6 gets the point fix?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-177
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences, understood and safe fix).
Workaround: None needed: the server-terminating part is already fixed on 26.6 by #2396.
Consequences: A cleanup refusal after a durable repoint reports a failed commit that actually succeeded.
Exposure: Needs a transient append refusal during post-repoint cleanup.
Fix: No 26.6 patch exists (the historical helper `fb035142262` is in neither line), 14-18 h.
Effect on this task: The 26.6 half (AC2) is dropped; the task continues for 26.8 (cleanup and the CAS-disk regression).
---
<!-- COMMENTS:END -->
