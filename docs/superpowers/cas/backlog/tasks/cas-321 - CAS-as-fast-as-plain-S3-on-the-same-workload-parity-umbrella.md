---
id: CAS-321
title: Match plain S3 performance on the same workload
status: To Do
assignee: []
created_date: '2026-09-28 16:46'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:high'
  - 'theme:parity'
  - 'area:write-path'
  - 'area:gc'
  - 'area:read-path'
  - 'origin:review'
  - 'confidence:solid'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:epic'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:2w'
  - '26.6:out-by-freeze'
dependencies:
  - CAS-77
  - CAS-85
  - CAS-176.1
  - CAS-176.2
  - CAS-176.3
  - CAS-176.4
  - CAS-167
  - CAS-83
  - CAS-286
  - CAS-287
  - CAS-29.1
  - CAS-29.9
  - CAS-72
  - CAS-13
  - CAS-79
  - CAS-16
  - CAS-25
  - CAS-75
  - CAS-285
  - CAS-223
priority: high
ordinal: 400000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** CAS currently needs more object-store requests than plain S3 on the measured workload.

**Example.** The 2026-09-28 cycle took 3.1 times as long and used 83 GETs and 64 PUTs.

**Goal.** Measure comparable workloads and reduce CAS costs to the stated stage gates.

**Details.**
- Umbrella for the plan that makes a CAS disk cost no more than a plain S3 disk per operation, and less where CAS can dedup or inline.
- Yardstick: the same workload on the same store with the same cache, three numbers per operation (wall, S3 requests by kind, bytes), CAS vs plain S3.
- Baseline 2026-09-28 (tmp/cas223/rig, RustFS rc.3, CI env): create / 3 insert / select / drop cycle = 83 GET + 64 PUT on CAS vs 12 + 31 on plain S3; wall 3.1x (release) after the CAS-223 fixes A+B, 4x before.
- Root causes and measurements: docs/superpowers/reports/2026-09-28-cas-223-rca/RCA.md.
- Stages and gates (each stage = one or two reviewable pull requests to antalya-26.6, one mechanism each, numbers before/after in the description): 0 yardstick and CI observability; 1 break the GC feedback loop (drain through the hot-key lane, debris off the round, exact life probes): all rounds succeed under create/drop, catalog bounded, round time flat; 2 foreground cost independent of pool size (CAS-176.1 plus per-namespace catalog lookup): slope of ms/cycle over catalog entries = 0; 3 requests per cycle <= plain S3 (one transaction per part removal, no _ckpt per append, zero-GET publish): GET <= 12, PUT <= 31, wall <= 1.0x; 4 write latency (publish outside DataPartsLock, buffers): wide insert <= plain S3; 5 read path where CAS can win (one-GET part open, inline by size): SELECT/ATTACH GETs <= plain S3, duplicate-content card: fewer bytes and PUTs than S3; 6 consequence: sanitizer CAS shards fit the 6 h budget (CAS-223 closes).
- Existing tasks are linked as dependencies and labelled theme:parity; the subtasks of this umbrella are the new items only.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Yardstick reports wall, requests by kind and bytes for CAS and plain S3 on identical store and cache, for the cards: create/insert/drop cycle, wide insert, ATTACH 200 parts, mutation, concurrent lightweight delete, column-subset SELECT, duplicate content
- [ ] #2 Stage gates met in order: 1 all GC rounds succeed and round time flat under create/drop; 2 ms/cycle slope over catalog size = 0; 3 GET <= 12 and PUT <= 31 per cycle and wall <= 1.0x plain S3; 4 wide insert <= plain S3; 5 SELECT/ATTACH GETs <= plain S3 and duplicate card below S3 in bytes and PUTs
- [ ] #3 TSan and MSan cas s3 storage stateless shards finish within 1.2x of the s3 storage shards of the same run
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
2026-09-28 correction (owner question 'is _ckpt not on every append safe?'): no, not as 'skip the checkpoint and ack anyway'. The ref-stream model CaRefTableSnapshotLogCore carries the sabotage SabotageAckBeforeFrontier ('acknowledge a durable log before _ckpt.committed_through') precisely because the acked-durability and GC frontier proofs (NoAckedLoss; a round may run destructive work only while holding a frontier proof taken from the exact _ckpt.committed_through) require the client ack to follow the checkpoint that covers the entry. The safe shape of stage 3 is group commit: several appends of a flush group share ONE _ckpt PUT and are acked after it (CAS-287 combine window; CAS-176.2 removes the _ckpt GET, not the PUT). DRAFT-26's 'every N flushes or T seconds' is admissible only with the ack deferred to that checkpoint, which is the same thing as a combine window, and it needs a model row before any code (AGENTS.md invariant 5).

CAS-487 acknowledges an append with no `_ckpt` write. The recorded rule "the client ack follows the checkpoint that covers the entry" is replaced by the mount lease recheck. The stage 3 gate "no `_ckpt` per append" is met. The acked-durability and GC frontier arguments of this umbrella must be restated for that rule. Dependencies CAS-167, CAS-176.1 and CAS-176.2 are subsumed or obsolete as noted on each.

2026-11-17: PR 2831 (https://github.com/Altinity/ClickHouse/pull/2831, merged as 0aa837e942e) delivers the per-append and promote request cuts: a lone INSERT 25 -> 14 store requests, 22.2 -> 11.6 ms on a local RustFS stand. Children: CAS-176.1 and CAS-176.3 landed (176.1 keeps one open test criterion), CAS-176.2 and CAS-167 closed as obsolete, CAS-85 partly (a shard killed by the job time limit uploads no dump), CAS-79 and CAS-223 open. Upload pool default is 64 (9fbdefb5711).

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): partly done. Evidence: AC1: `utils/cas-yardstick` (master branch) has all seven cards of AC1 plus `compact_insert`, six policies, paired ratios; full run in `docs/superpowers/cas/reports/2026-12-21-test-results/gen.py:354` (master branch). AC2/AC3 not met (below). Left: AC2: cold/hot CAS/plain-S3 wall ratios in that run: `wide_part_insert` 1.28/1.23, `compact_insert` 1.17/1.32, `attach_200` 1.31 cold (gates need <= 1.0); `cycle` 0.53/0.51, `dup_content` 0.90/0.82 pass. GET <= 12 and PUT <= 31 per cycle not reported. AC3: no CI evidence of the 1.2x sanitizer-shard bound; children .3 .4 .5 .6 open.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: umbrella with open dependencies (CAS-79, CAS-83, CAS-176.4, CAS-286, CAS-287, CAS-223 among them); task notes of 2026-11-17 record the partial delivery by PR 2831 (lone INSERT 25 -> 14 requests) and the parity gates are not met. Changes: none. Would settle it: a current yardstick run (AC1) against the 26.8 code; the stage-3 'no _ckpt per append' gate is already met and the stage text and the restated frozen-frontier argument (see notes) need re-planning by….
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: keep the parity goal and replace the stale protocol, baseline and CI gates.
Size: L -> XL (label updated). Estimate: 6–9 d baseline and gates.
Assessment: size L -> XL, estimate 6–9 d (bucket 2w), complexity high, risk high, certainty high.
Recommendation: rewrite the task: Establish matched current measurements before committing to a sequence of request cuts, then use each child to close a measured gap.
Finding: Seven cards exist. Plain S3 cycle GETs were 6, not 12. Generation 3 and unequal CI shards require fresh paired gates.
Remaining work: Start with CAS-321.1's harness on current 26.8 intent, its base and the same-binary plain-S3 policy. Treat 26.6 as a separate supported-line measurement if it remains in scope. Use matched cache, provider, randomization, work and repeat order. Preserve archive counters, add raw provider verbs/bytes to validate them, and split quiet foreground from a concurrent-GC run.
Links: Stage 0 CAS-321.1, CAS-77, CAS-85/CAS-321.2. Stage 1 CAS-321.3/.4/.8, CAS-29.1/.9, CAS-72 and CAS-463. Stage 2 CAS-321.5 and CAS-95.3. Stages 3–4 CAS-83, CAS-286/287, CAS-487/488, CAS-176.1/.3, CAS-321.6/.9/.10, CAS-13 and CAS-79.
Owner questions: 1. Is the release gate for 26.8 intent only, or must 26.6 also reach parity? 2. Does the 1.2× CI gate mean time on a common test set under matched conditions, aggregate normalized test work, or wall time of production lane configurations?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-321
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: CAS is slower than plain S3 (performance umbrella).
Exposure: All CAS users.
Fix: 6-9 working days for baselines.
Effect on this task: 26.6 is not held to parity; the umbrella continues for 26.8.
---
<!-- COMMENTS:END -->
