---
id: CAS-393
title: Make CAS insert retries safe after an uncertain commit
status: To Do
assignee: []
created_date: '2026-10-15 08:43'
updated_date: '2026-12-22 14:45'
labels:
  - 'user-impact:high'
  - 'area:ref-ledger'
  - 'risk:high'
  - 'confidence:solid'
  - 'impact:wrong-result'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:high'
  - 'estimate:more'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
dependencies: []
priority: high
type: bug
ordinal: 491000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An insert can return an error after its CAS commit may have landed. A retry can duplicate rows or skip rows that were never committed.

**Example.** With `non_replicated_deduplication_window` enabled, a failed commit can leave a block id in the local deduplication log. The retry then reports a duplicate even if no part was durable.

**Goal.** Tie durable deduplication to final part publication so a retry can safely resolve the earlier outcome.

**Details.**
- The original proposal below puts the id in the promote entry. Promote publishes a temporary ref, so final-name publication needs the binding instead. Review the whole transaction and snapshot design.
- Historically, a CAS INSERT whose ref-log commit has an unknown outcome (PUT without a definite answer) can only answer the client with an error; a client retry then duplicates the rows if the write landed. `non_replicated_deduplication_window` did not help in the historical reproduction: the local dedup log is written before the CAS commit and is not tied to its outcome, so a failed write leaves its block id and the retry is skipped (acknowledged loss), while dropping the id on failure turns a landed write into a duplicate.
- The original design direction was to store the insert block id (or insert_deduplication_token) as an optional field of the ref-log promote entry, so it is durable exactly when the insert is. Recovery replays entries and rebuilds the window of recent block ids; the window moves into the snapshot/_ckpt so compaction does not lose it; N = non_replicated_deduplication_window. On a retry: run recovery first (resolves the unknown outcome), then check the block id: present -> success without insert, absent -> insert. For CAS tables the local dedup log becomes a cache or is disabled. Not in the part manifest: parts are content-addressed and outlive the insert (relink, merge).
- Open questions included whether the 26.6.4 ref-log parser ignores unknown keys (format frozen; see CAS-328; downgrade must keep working); async inserts; ReplicatedMergeTree on CAS (Keeper already dedups). Reproduction and analysis: tmp/dupcheck/REPORT.md (CAS base fef96d50e69).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-10-15: https://github.com/Altinity/ClickHouse/pull/2577 makes the commit error texts honest (durable but not acknowledged / outcome unknown / nothing is durable); it does not fix the duplicate or the dedup loss.

2026-11-04: the #2577 audit (https://github.com/Altinity/ClickHouse/pull/2577, alsugiliazova 2026-10-23, Medium) names the loss case: with non_replicated_deduplication_window > 0, MergeTreeSink::commitPart records the block id before the CAS commit and keeps it when the commit throws, so a client retry is reported as a duplicate and writes nothing, also when nothing was durable. Owner decision: not fixed in #2577; covered by this task (block id written in the same ref-log transaction).

2026-12-22: CAS-656 records a loss that needs no deduplication (a covering merge removes the late-durable part at the next table load) and proposes the small shared-code change that drops the deduplication record on a failed rename. Do both tasks together.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: no block id in the ref-log promote entry in Pool/CasRefLedger.h or Formats on the checked branch; task notes 2026-11-04 record the owner decision to cover the dedup loss here. Changes: label area:refs -> area:ref-ledger; size unset -> medium (M): format-carrying entry plus parser compatibility question plus tests; risk set to high; confidence set to solid; impact:wrong-result; type unset -> bug: retry duplicates or is wrongly reported as duplicate. Size: M. Would settle it: direct read of the promote entry schema.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: both failure modes remain relevant, but current INSERT first publishes a temporary ref and installs the final part with a separate Move.
Size: M -> L (label updated). Estimate: 8–12 d.
Assessment: size M -> L, estimate 8–12 d (bucket more), complexity high, risk high, certainty high.
Recommendation: rewrite the task: Specify non-replicated deduplication at final-name publication and split commit semantics, compatibility and integration coverage into deliverable tasks.
Finding: Promote publishes a temporary ref. Bind dedup IDs to final-name publication and preserve them through replay and snapshots.
Remaining work: - Pin the 26.8 contract with a failing-first SQL integration fixture before changing the format. Target the final move's exact transaction via a backend journal or deterministic fault seam. Independently exercise never sent/refused, landed then unreadable, and landed with successful settlement.
Links: CAS-328 established unknown-key handling, not a safe writer activation policy. CAS-394/CAS-487 explain the retired checkpoint reproduction. Share the fault fixture and outcome semantics with CAS-395.
Owner questions: 1. Should the first release support only CAS-only non-replicated tables, or also promise one dedup window across mixed CAS/non-CAS part placement? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-393
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н8, gate G1: no silent wrong result or data loss).
What a user meets: A retried `INSERT` with `non_replicated_deduplication_window > 0` answers success but the part is absent.
Trigger and evidence: Mechanism found by reading the code; not reproduced and not excluded.
Workaround today: None recorded.
This task's part: Makes a CAS `INSERT` retry idempotent by recording the block id in the ref-log promote entry.
Needs: An experiment: fail the reply after the id is written and before publication, retry, then `count()`.
---
<!-- COMMENTS:END -->
