---
id: CAS-332
title: >-
  Stress hung-check red on PR 2452: unbounded fuzzer INSERT into a granularity-1
  table; writeTempPart ignores KILL QUERY
status: Done
assignee: []
created_date: '2026-09-30 20:54'
updated_date: '2026-11-22 22:27'
labels:
  - ci
  - mergetree
  - 'theme:ci-stabilization'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:decision'
  - 'upstream:not-found'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
dependencies: []
priority: low
type: research
ordinal: 421000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Return-item from PR https://github.com/Altinity/ClickHouse/pull/2452 CI (stress amd_asan_ubsan, cas s3 storage): "Hung check failed, possible deadlock found". RCA in the session scratch `tmp/ci-2452-stress/rca.md`: not a deadlock, not CAS. An AST-fuzzer variant of `INSERT INTO tab_00625 SELECT ... FROM system.numbers` (test `00625_summing_merge_tree_merge`, `LIMIT` dropped by the fuzzer) writes a 1,048,449-row Wide part into a `SummingMergeTree` with `index_granularity = 1`: ~1M granules x 4 columns under ASan + ThreadFuzzer, single stack sample in `MergeTreeDataPartWriterWide::writeSingleGranule`. `KILL QUERY` at +18 min had no effect: `MergeTreeDataWriter::writeTempPart` checks no cancellation. Sibling PRs 2451, 2444, 2442, 2440, 2437, 2427, 2419, 2409 pass the same job.

Two possible actions, both generic (upstream code): (a) a cancellation check in the part writer loop so `KILL QUERY` stops a long insert; (b) a fuzzer/test-side bound for granularity-1 tables. Neither is CAS work; file upstream if it recurs.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Decide: upstream issue with the stack and the reproduction, or close as fuzzer noise after one clean re-run
<!-- AC:END -->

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
created: 2026-11-21 08:27
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 src/Storages/MergeTree/MergeTreeDataWriter.cpp has no cancellation or kill check in the part writer path; upstream search 'writeTempPart cancel' returned no PR; the task has no later note on a re-run. Changes: risk set to low; confidence set to plausible; label needs:decision; type unset -> research: AC1 is to decide between an upstream issue and closing as noise. Would settle it: whether the stress hung-check recurred on any later PR (task says close as fuzzer noise after one clean re-run). Upstream: not-found. Owner question: File an upstream issue for the missing KILL QUERY check in writeTempPart, or close as fuzzer noise after a clean re-run?
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the generic fuzzer mitigation and coverage shipped on 26.8, while the 26.6 backport and incident-specific verification remain open.
Size: unset -> S (label updated). Estimate: 1–2 h or 5–8 h for 26.6.
Assessment: size S, estimate 1–2 h (bucket half-day), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Reduce it to 26.6 mitigation and evidence collection, with any general in-task insert cancellation tracked upstream separately.
Finding: Both fuzzer limits shipped on 26.8. The 26.6 backport and a matching stress rerun remain open.
Remaining work: For AC1, record the delivered mitigation and fetch an archived or future matching stress result with evidence of the affected seed or an equivalent bounded case. Sibling passes do not establish a same-SHA rerun. If 26.6 is still supported, port both limit changes and their settings stripping together.
Links: CAS-450 tracks disposition. CAS-322 and CAS-355 cover different stress failures. A release backport is a candidate for a single generic stabilization commit if 26.6 is in scope.
Owner questions: 1. Backport the fuzzer limits to 26.6, or close the CAS tracker after confirming the 26.8 stress result and leave generic in-task cancellation upstream?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-332
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: A fuzzed insert can tie up a stress worker (CI).
Exposure: CI only.
Fix: 5-8 h for 26.6.
Effect on this task: The 26.6 fuzzer-limit port is dropped; candidate to close once the 26.8 stress result is confirmed.
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Closed 2026-11-22 by the owner's decision: the whole remaining scope was a port to antalya-26.6, which is feature-frozen (only critical fixes: no workaround, severe, broad, safe).
---
<!-- COMMENTS:END -->
