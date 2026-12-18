---
id: CAS-336
title: Count legacy garbage collection marker reads
status: Done
assignee: []
created_date: '2026-10-01 07:22'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - gc
  - observability
  - 'area:observability'
  - 'risk:low'
  - 'confidence:plausible'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:obsolete'
  - 'deep-20261122:close-obsolete'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'estimate:1h'
dependencies: []
priority: medium
type: enhancement
ordinal: 428000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Count garbage collection (GC) reads of legacy blob `.meta` markers during graduation and condemn-delete.

**Why.** The `CAS-30` stand run could not measure marker reads per round. Current intent-based GC no longer uses those legacy read sites.

**Goal.** Verify the G1 claim of one marker read per admitted graduation candidate on a stand, not only in gtest.

**Details.**
- The `tmp/cas30/gc-ab/REPORT.md` run in the `gc-request-cuts` worktree on 2026-10-01 saw `CASGCGet` report 19-26 reads per graduating round on both binaries. Hundreds to thousands of entries graduated. The marker reads went through the fold read-ahead pool and were attributed elsewhere or not at all.
- The original proposal was `CASGCMetaGet`, or separate events for the graduation gate/read-ahead and the condemn-delete job. Add the counts to the `cas_gc_log` round row and `gc-ab` `t3.py`.
- Intent GC removed the legacy marker read sites. `CASBlobIntentGet` counts deletion-intent GETs in `src/Common/ProfileEvents.cpp:894`. Worker attribution is tracked by `CAS-135`; see also `CAS-29.4`, `CAS-329`, and `CAS-289.3`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Document ProfileEvent counts for graduation gate/read-ahead and delete job `.meta` GETs in `docs/en/antalya/cas/architecture/garbage-collection.md`.
- [ ] #2 Add the per-round count to `cas_gc_log`.
- [ ] #3 Show `.meta` GETs per graduating round for base and PR1 in the `gc-ab` stand report.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

2026-11-30 review: closed, intent GC removed the legacy marker read sites; `src/Common/ProfileEvents.cpp:894` defines `CASBlobIntentGet` for intent reads.

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: cas-pr1: no CASGCMetaGet-style event in src/Common/ProfileEvents.cpp (only CASGCGet, line 942); the graduation gate (confirm_condemned_marker) is gone from src/Disks, only CASGCRetiredGraduated remains in Gc/CasGc.cpp. Changes: area set to observability; size unset -> small (S): one event, one log column, doc line; risk set to low; confidence set to plausible; impact:operability; type unset -> enhancement: better observability of an existing capability. Size: S. Pointers stale: graduation gate/read-ahead of .meta markers no longer exist; gc-ab t3.py and tmp/cas30 paths are in another worktree. Would settle it: Whether the condemn-delete job still GETs blob .meta markers in the blob-intents GC; if not, the task is obsolete.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: rewrite -> obsolete (high), CHANGED: intent GC removed both legacy read sites, and intent GETs already have a key-class event.
Size: S -> XS (label updated). Estimate: 0.5 h closure.
Assessment: size S -> XS, estimate 0.5 h (bucket 1h), complexity low, risk low, certainty high.
Recommendation: close as obsolete: Retire the intent-line task and track accurate worker attribution in CAS-135, with legacy qualification only if a marker-based release still needs it. (no obsolete status exists in this backlog: status unchanged, label only)
Finding: Intent GC removed both .meta GET sites. Legacy markers count under CASBlobGet, and worker attribution remains open.
Remaining work: Close the intent-line request and attach the legacy mapping and limits of the A/B. For intent-line cost reporting, use CAS-135 to attribute the existing `CASBlobIntentGet` at the actual worker boundary and compare with proxy wire events for retries and errors.
Links: Follow-up from CAS-30; overlaps legacy CAS-29.4 and CAS-329. Intent attribution belongs with CAS-135 and feeds CAS-289.3. No intent-line stabilization commit for `.meta` counters.
Owner questions: 1. Is the historical G1 read-budget qualification still needed for supported marker builds on 26.6 or pre-intent 26.8, or can it be retired with this task?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-336
---
<!-- COMMENTS:END -->
