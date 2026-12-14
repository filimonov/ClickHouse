---
id: CAS-535
title: Keep GC object checks moving in parallel
status: To Do
assignee: []
created_date: '2026-11-24 15:39'
updated_date: '2026-12-14 16:55'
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

- From CAS-29.5 (merged 2026-11-30):
  - The two tasks disagree on the discard fix. CAS-29.5 recorded that its discard rule (discard pending hints whose key sorts before the key being taken) was rejected by measurement on 2026-09-30. CAS-535 records a review-agreed fix of 2026-11-24 with two positions in the sorted candidate vector (see (c) above). Compare against the 2026-09-30 numbers below before landing it.
  - `topUpHeadHints` (`CA/Gc/CasGc.cpp:1825-1830`, later `:2200`) hints only while `reads.pending() < reads.window()`. `head_candidates` is a superset in the merge's key order, so hints for keys the merge already passed are never taken, pin the window, and every later `takeHead` (`:1852`) degrades to a serial HEAD.
  - AWS soak 2026-09-04: misses 862 = inline HEADs 860, `Wasted` exactly 64 (the window). `fold_reduce` took 128 s for 1,261 condemns, versus 42 s for 1,793 with a free window.
  - The GCS no-chaos soak shows the same signature with `epoch_crossings = 0`, so a second pinning mechanism may exist. On otel.demo the effect is small (`Wasted` 0.5%, audit F24).
  - The rule tried in September: before topping up, and on any miss with `pending() == window()`, `discardHead` every pending hint whose key sorts before the key being taken (counted as `CASGCReadAheadWasted`), then top up.
  - Provenance: `BACKLOG/gc.md#gc-condemn-head-read-ahead-pinned-window` (task part and GCS confirmation; the recovery-walk sibling is `gc-recovery-walk-hint-guard`). Verified 2026-09-26 against `59494ebf366` and `0dbbd797792` (no discard rule on either). Spec: `docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md#a2-pinned-head-window`. Soak report: `docs/superpowers/cas/2026-09-04-gcs-soak-15min.md`. Parent: CAS-29, stage A2. Milestone `m-1`; priority was low. Files: `CA/Gc/CasGc.cpp`, `CA/Gc/CasGcReadAhead.h`.
  - Deep study 2026-11-22 (verdict obsolete, high; 15-30 min to close): the pin still exists. The rejected patch lowered misses but added thousands of HEADs in long runs. Full notes: `docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md`, section CAS-29.5. Grooming 2026-11-21 found `topUpHeadHints` still at `CasGc.cpp:2200` without the discard rule.
  - The September gtest (AC #1 below) was removed with the patch: `aa51587b5c1^:src/Disks/tests/gtest_cas_gc_fold.cpp:1433-1455,1470-1530`. The current `ReduceCondemnsTheSameBlobsWithTheSameHeadsAtConcurrencyOneAndEight` fixture gives each removed blob one edge and has no candidate gaps (`src/Disks/tests/gtest_cas_gc_read_ahead.cpp:509-526`).
  - The recovery-walk lookahead is a separate request stream. No stabilization code commit.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A gtest with a gapped candidate superset matches hits, misses and wasted per round against the sequential oracle
- [ ] #2 On a mass-removal round `CASGCReadAheadMiss` is within one window of zero
- [ ] #3 A local reproduction of the GCS pinning without an epoch crossing either shows it is the same mechanism or names the second one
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
Merged from CAS-29.5 (2026-11-30):

First recorded: 2026-09-04 (afbff0a95d3, by 'gc-condemn-head-read-ahead-pinned-window')

2026-09-30: implemented on the branch (e691f7d7c13, 091f93a5422, 3ecbc8d541b), measured, removed (aa51587b5c1). Rejected by measurement; priority lowered. Branch `cas/gc-request-cuts` (worktree `gc-request-cuts`, base antalya-26.6 @e2dd0f5d343, HEAD 1edf28f2a9a on 2026-09-30; not pushed, no PR).
- GC round every 10 s (ca-soak S11 ci): read-ahead misses 48 -> 48, HEAD requests within the run-to-run spread.
- One round per 300 s: the rule RAISES the HEAD requests a round issues by 15-34% of takes (totals 21063 / 19532 without it, 25443 / 24319 with it, about +4.4k per run); about 3.6-4.1k inline HEADs move to read-ahead; `fold_reduce` -5% without latency, inside the spread with 20 ms per request. Source: `docs/superpowers/reports/2026-09-30-cas-gc-request-cuts/04-leak-verdict-rca-and-head-window.md`, `docs/superpowers/reports/2026-09-30-cas-gc-request-cuts/03-long-rounds-and-latency.md`.
- Reopen only with a workload where inline HEADs dominate a round, and with a rule that does not hint candidates it then discards.

2026-12-14: PR 3076 (https://github.com/Altinity/ClickHouse/pull/3076) merged into `antalya-26.8` as merge commit `328204eef0b9`. It carries the commits of PR 3000 and PR 2534, which GitHub marked merged at the same time. PR 3000 runs the `HEAD` of a blob that lost its last reference on the GC I/O pool and gives each kind of `HEAD` its own read-ahead window; `cas_gc_io_concurrency` defaults to 48. The three acceptance criteria (gapped-superset gtest, `CASGCReadAheadMiss` on a mass removal, GCS pinning) are not re-checked against the merged tree.
<!-- SECTION:NOTES:END -->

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
