---
id: CAS-394
title: >-
  Do not roll back a part whose ref-log promote PUT is durable when only the
  _ckpt publish failed
status: Done
assignee: []
created_date: '2026-10-15 08:43'
updated_date: '2026-11-22 22:27'
labels:
  - 'area:ref-ledger'
  - 'impact:wrong-result'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
dependencies: []
priority: high
ordinal: 492000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Reproduced: when the _ckpt publish fails after the promote ref-log PUT returned Committed, the INSERT gets Code 210 and the part is rolled back in memory, but recovery always replays the chunk. A restart (crash or graceful) before the background cleanup drops the ref (~5 min observed, idle backoff up to 600 s) brings the part back; a client retry duplicates the rows. Options: (C) revert the rolled-back CAS part promptly instead of waiting for the cleanup backoff — shrinks the window, cannot close it during an outage; (D) treat a Committed PUT with a failed frontier publish as success and keep the part — closes it, but reverses the 'frontier before waking a waiter' and 'a stale runtime must not acknowledge' rules; needs the ref-ledger TLA model first (why the rule exists, and that no path drops a committed chunk). The audit docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w1-reflog.md marks this checkpoint publication AMBIGUOUS-AS-DEFINITE.
Reproduction and analysis: tmp/dupcheck/REPORT.md (CAS base fef96d50e69).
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

2026-11-05: ReplicatedMergeTree branch of the C10 window confirmed by code (review of PR 2577 by k-morozov). MergeTreeData::Transaction::renameParts makes the CAS promote durable before the Keeper multi (ReplicatedMergeTreeSink::commitPart); when the _ckpt publish throws there, the part never reaches Keeper and StorageReplicatedMergeTree::checkParts moves it to detached/ignored_<part> at the next start. So for ReplicatedMergeTree the window ends in a silently detached part, not a duplicate: no block id in Keeper, a client retry is not deduplicated and lands a second copy only if someone ATTACHes the ignored part. For MergeTree the restart-before-cleanup duplicate stands as reproduced. Any fix here must handle both engines; the texts in PR 2577 say the behaviour per engine.

After CAS-487 merges the trigger of this task is gone: no `_ckpt` publish follows the promote ref-log `PUT`, so it cannot fail after `Committed`. The same window (durable, not acknowledged, part rolled back) remains for `NeedsRecovery` and `Wedged` appends. That residual belongs with CAS-395.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: task note: after CAS-487 no _ckpt publish follows the promote PUT; Formats/CasRefLogFormat.cpp:31 `!next_epoch` shows CAS-487 generation 3 is on the checked branch. Changes: label area:refs -> area:ref-ledger; impact:wrong-result. Links: residual window belongs to CAS-395; related CAS-393. Would settle it: that the promote path on this branch no longer publishes a _ckpt after Committed (CasRefCkpt.cpp still exists); residual NeedsRecovery/Wedged window is tracked by CAS-395.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: generation 3 removes this trigger on 26.8, but 26.6 still has the per-append checkpoint dependency.
Size: unset -> M (label updated). Estimate: 2 days for 26.6 decision.
Assessment: size M, estimate 2 days (bucket 2-3d), complexity high, risk high, certainty high.
Recommendation: rewrite the task: Close the checkpoint-specific scope for 26.8, record the 26.6 support decision, and carry forward only the remaining append outcomes in CAS-395 and retry semantics in CAS-393.
Finding: 26.8 no longer publishes a per-append checkpoint. 26.6 still can fail it after promote is durable.
Remaining work: For 26.8 the targeted fix already exists. In CAS-395 replace the legacy checkpoint-stall setup with operation-specific faults at `PostDurableInstall` and unresolved log create, then verify startup visibility, detach and retries for both engines. CAS-393 owns durable dedup. For 26.6 first retain a targeted post-promote checkpoint regression with a positive control that the exact log committed.
Links: CAS-487 delivered the protocol change. CAS-395 absorbs remaining promote outcomes, CAS-393 the retry contract, and CAS-177 covers a separate rename callback failure. This is not a stabilization-sized runtime change for 26.6.
Owner questions: 1. Should 26.6 carry the documented legacy checkpoint outcome until upgrade, or receive a separate compatibility-preserving correctness fix?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-394
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: understood and safe fix).
Workaround: None.
Consequences: A failed checkpoint advance after a durable promote can bring a part back at startup (duplicate rows after retry, or a detached part).
Exposure: Needs a store failure exactly between the log PUT and the checkpoint advance.
Fix: No 26.6 fix exists; it needs design and modelling of the engine/ledger handoff, an L effort the study calls not stabilization-sized.
Effect on this task: 26.6 keeps the documented legacy outcome until upgrade; the 26.8 scope is closed and the rest lives in CAS-395 and CAS-393: candidate to close.
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Closed 2026-11-22 by the owner's decision: the whole remaining scope was a port to antalya-26.6, which is feature-frozen (only critical fixes: no workaround, severe, broad, safe).
---
<!-- COMMENTS:END -->
