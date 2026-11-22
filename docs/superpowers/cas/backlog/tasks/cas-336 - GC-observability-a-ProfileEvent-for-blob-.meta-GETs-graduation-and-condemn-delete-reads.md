---
id: CAS-336
title: >-
  GC observability: a ProfileEvent for blob .meta GETs (graduation and
  condemn-delete reads)
status: To Do
assignee: []
created_date: '2026-10-01 07:22'
updated_date: '2026-11-22 00:58'
labels:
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
The CAS-30 gc-ab stand run (tmp/cas30/gc-ab/REPORT.md in the gc-request-cuts worktree, 2026-10-01) could not measure the number of marker reads per round: no event separates blob .meta GETs from other GC reads. CASGCGet reports 19-26 per graduating round on both binaries while hundreds to thousands of entries graduate, so it does not count the graduation marker reads (they go through the fold read-ahead pool and are attributed elsewhere, or not at all). Add a dedicated ProfileEvent for .meta GETs issued by the gate / read-ahead and by the condemn-delete job (CASGCMetaGet or split per site), expose it in the cas_gc_log round row next to the graduation fields, and make the gc-ab t3.py pick it up. Needed to verify the G1 claim (one marker read per admitted graduation candidate) on a stand instead of only in gtest.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 ProfileEvent(s) for blob .meta GETs by the graduation gate/read-ahead and by the delete job exist and are documented in docs/en/antalya/cas/architecture/garbage-collection.md
- [ ] #2 cas_gc_log round row carries the per-round count
- [ ] #3 gc-ab stand report shows .meta GETs per graduating round for base and PR1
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
