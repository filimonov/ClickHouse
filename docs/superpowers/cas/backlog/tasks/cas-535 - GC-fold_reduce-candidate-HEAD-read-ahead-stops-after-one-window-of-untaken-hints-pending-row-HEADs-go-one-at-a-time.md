---
id: CAS-535
title: Keep GC object checks moving in parallel
status: To Do
assignee: []
created_date: '2026-11-24 15:39'
updated_date: '2026-11-24 20:18'
labels:
  - 'user-impact:high'
dependencies: []
ordinal: 640000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection can check objects one at a time even when parallel reads are configured. Long rounds delay cleanup and increase storage costs.

**Example.** A real S3 round spent 2,229 s on 15,808 candidate `HEAD` requests.

**Goal.** Keep useful checks in the read-ahead window and measure the remaining bottlenecks.

**Details.** The measurements and proposals below are from 2026-11-24. `Gc/CasGc.cpp:2570` still fills the candidate window; CAS-29.5 also tracks the pinned-window mechanism.

Measured on real S3 2026-11-24 (one request about 141 ms; tmp/intents/measure/phases/REDUCE.md, HEAD-RCA.md, review HEAD-REVIEW-astra.md). fold_reduce is one third of long-round time after the walk was sped up.

- (c) Suppressed round, stand s3d round 6: 15,808 zero-candidate HEADs one at a time, 2,229 s. Cause (code-confirmed, keys not observed): topUpHeadHints (Gc/CasGc.cpp:2529-2534) hints sorted candidates while heads.size() < window; a candidate the merge never takes (an untouched parent edge survives; or the blob has a condemned parent row and settles through inline peek_head) keeps its slot; discardReservedReads (CasGc.cpp:4513) covers only pending and spared reservations. After one window (64 at width 16) of such hints nothing is admitted. CASGCReadAheadWasted = 64 exactly after that round, 0 after the clean round before. Can happen in any round, not only an incomplete one. Predates the 2026-11-24 read-ahead commits.
Fix agreed by review: two positions in the existing sorted candidate vector: discard issued hints the ascending merge has passed, skip unissued keys already passed, keep the slot of the current ref, drain at shard end. Safe: a passed candidate has no later consumer. The HEADs themselves must stay (the token goes into the row and the intent key).
Test: commit a baseline fold with the keep edges first; put a fresh candidate before the stale run and enough fresh ones after; count candidate HEADs on the round thread versus workers; compare condemned refs, row tokens and intent keys with width 1.

- (b) Complete round, stand s3e round 7: about 1,055 s = one cold HEAD round trip per pending parent row (7,817 rows). Each fresh candidate refills the window, a pending row finds no free slot, take_pending hints its own key and takes it at once. Leading explanation, not proven for every row. 'Reserve half the window' was rejected as a private cap; alternative: one admission rule over the nearest upcoming refs from candidates and the parent-row scan. First a mixed-row red test.
Safety note from the review: an earlier pending HEAD can turn 'changed' into 'unchanged' at the decision, but the delete is conditional on the token of that same HEAD, so a replaced body is not deleted.

- (a) The orphan manifest sweep runs inside the fold_reduce timer: 129-210 s per complete round (budget 5,000 ref-log reads at about 28/s, about 4 in flight: why not known). PR 2800 put the sweep on an interval after these measurements; re-measure.

Also: add per-phase counters of HEADs ready ahead versus awaited to the fold_reduce row (HEAD and LIST never appear in system.blob_storage_log).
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
author: Claude
created: 2026-11-24 19:38
---
2026-11-24: PR 2941 merged into antalya-26.8 as 5d403850d26 (head 41f7c4935be). Not in it: c138c66a926 (candidate HEAD read-ahead fix, CAS-535 part c) and b0fb702cc1a (unit suite 272 s -> about 100 s, CAS-536); both sit on local branch work/antalya-26.8/cas-gc-followup-1, gated in release and ASan, reviewed, waiting for a new PR.
---

author: Claude
created: 2026-11-24 20:18
---
Correction: after the merge of PR 2941 the follow-up commits on local branch work/antalya-26.8/cas-gc-followup-1 are d052eea7ef0 (candidate HEAD read-ahead fix, part c) and f1eead38b8d (CAS-536). The hashes c138c66a926 and b0fb702cc1a in the note above were the commits before the branch was rebuilt on the merge.
---
<!-- COMMENTS:END -->
