---
id: CAS-395
title: Reproduce outcomes of failed part publication for each operation
status: To Do
assignee: []
created_date: '2026-10-15 08:43'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'complexity:medium'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'risk:medium'
  - 'estimate:2w'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
dependencies: []
priority: medium
type: research
ordinal: 493000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Reproduce uncertain part publication for merges, mutations, partition operations and fetches. Record each outcome.

**Why.** An operation may report failure even though a durable write landed. Its visible result can differ by operation.

**Goal.** Produce an outcome table and decide whether each result is acceptable. Test temporary promotion, final `Move`, and Keeper registration separately.

**Details.**
- The following checkpoint reproduction describes the older format. Generation 3 changed checkpoint authority, so verify the current failure cuts before using the rig.
- On the historical base, the INSERT case was reproduced (a promote-stage _ckpt give-up after a durable PUT, rolled back in memory, replayed by recovery after a restart). CI shows merges, mutations, REPLACE/ATTACH PARTITION and fetch failing at promote too. Their visible effect may differ, e.g. a mutation result or a replaced partition reappearing after a restart while the operation reported failure. For each: reproduce with the stall proxy (tmp/dupcheck/rig/stall_proxy.py, .skip counter targets the promote _ckpt GET), state the outcome and whether it is acceptable. Also: ReplicatedMergeTree on CAS (by code the part has no Keeper entry and is detached as unexpected), async_insert=1, the unresolved-PUT (wedge) promote case. Reproduction and analysis: tmp/dupcheck/REPORT.md (CAS base fef96d50e69).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task text and its tmp/dupcheck reproduction; per CAS-394 note the NeedsRecovery and Wedged promote windows remain after the checkpoint change. Changes: label area:refs -> area:ref-ledger; size unset -> medium (M): several operations to reproduce with the stall proxy; risk set to low; confidence set to solid; type unset -> research: reproduce each operation and state the outcome. Size: M. Links: absorbs the residual window of CAS-394. Would settle it: per-operation outcome table (merge, mutation, REPLACE/ATTACH, fetch) not produced.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: The old checkpoint cut is 26.6-only, and the modern study must distinguish temporary promotion, final owner move and Keeper registration.
Size: M (unchanged). Estimate: 4–6 d matrix.
Assessment: size M, estimate 4–6 d (bucket 2w), complexity high, risk low -> medium, certainty high.
Recommendation: rewrite the task: Run a ref-operation-targeted failure matrix on current 26.8 and keep the old checkpoint injection as a separate 26.6 control.
Finding: A landed temp promote can pin blobs without loading a part. Final Move and Keeper registration need separate fault cuts.
Remaining work: Use exact namespace life, log key and operation as selectors. Reuse `PostDurableInstall` from `gtest_cas_ref_writer.cpp:4595–4642` for known durable install refusal. Extend the recorded upstream response-loss fixture in `tests/integration/test_cas_mount_renewal_retry/s3_fault_proxy.py:22–23,93–105,252` to cover landed-but-reply-lost plus unavailable exact settlement for `Wedged`, alongside proof of definite no-send/no-commit.
Links: Absorbs CAS-394's residual on 26.8; coordinate CAS-393's INSERT idempotency, CAS-411's pre-Keeper final-move fixture, CAS-186's release contract and CAS-485's promotion/move accounting. CAS-177 covers exception survival.
Owner questions: 1. Qualify the old checkpoint failure on supported 26.6 too, or use it only as historical evidence and certify the residuals on 26.8? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-395
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н7, gate G1: no silent wrong result or data loss).
What a user meets: An operation reported an error but its reference is durable: a part comes back after a restart (a duplicate on MergeTree, a detached part on Replicated).
Trigger and evidence: Mechanism found by reading the code; data loss or duplication was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Checks what a merge, mutation, `REPLACE`, `ATTACH PARTITION` and fetch leave behind when their ref-log promote fails; its failure matrix is the experiment for the item. Other tasks of the item: CAS-417, CAS-113, CAS-411.
Needs: An experiment: the failure matrix of CAS-395 on 26.8.
---
<!-- COMMENTS:END -->
