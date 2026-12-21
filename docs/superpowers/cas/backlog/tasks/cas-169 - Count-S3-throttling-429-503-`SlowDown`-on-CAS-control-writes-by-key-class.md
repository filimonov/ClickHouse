---
id: CAS-169
title: Count throttled CAS writes by object class
status: To Do
assignee: []
created_date: '2026-09-02'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:medium'
  - 'area:observability'
  - 'area:backend'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-7
dependencies: []
references:
  - src/Common/ProfileEvents.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.cpp
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f26
priority: low
type: enhancement
ordinal: 215000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Storage throttling counters do not identify the CAS object class.

**Example.** The otel.demo audit found 537 events in a week but could only infer their source.

**Goal.** Count throttled control writes by key class and document the signal.

**Details.**

Historical evidence and implementation context:

No `ProfileEvents` split `SlowDown` / 429 on CAS control writes by key class (`_ckpt`, `ref_catalog`, `gc/state`, lease objects); the generic `S3WriteRequestsThrottling` has no key.
otel.demo: 537 throttling events in the week, 49-154 per day outside restarts; the audit could only infer by correlation that the throttled requests are the writers' `_log` / `_ckpt` / manifest PUTs (F26, PLAUSIBLE). `blob_storage_log` does not record throttled attempts that later succeed (F29).
Needed as the before/after measurement for A1 (`_ckpt`), spec B1 (GC LIST removal) and hot-key phase B (`ref_catalog`).
New events must pass the event rule of CAS-2 (recurring operating state that changes operator action); throttling per key class does.

Provenance: BACKLOG/gcs.md#environment [cas-throttling-by-key-class]. Verified 2026-09-26: no such event in src/Common/ProfileEvents.cpp at 8b87aa15d21 or 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Per-key-class throttling counters exist and a gtest on an injected `SlowDown` increments exactly the class of the key
- [ ] #2 `docs/en/antalya/cas/operations/monitoring.md` lists the new events
- [ ] #3 One soak or stand reading records the split, turning audit F26 into a measured fact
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
First recorded: 2026-09-02 (9f87032fde6, by 'cas-throttling-by-key-class')

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: `CasRequestMetrics.cpp:15-17` outcomes `ok exists conflict miss error`; description (`:58`) points to generic `S3WriteRequestsThrottling`. No per-class throttle counter. The `object` label exists, so the class split is half there. Left: Throttle outcome or event per class, gtest, monitoring row, one stand reading. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 src/Common/ProfileEvents.cpp: grep for throttl / SlowDown among CAS events finds only CASRequestReissue (:1004), no per-key-class throttling counter. Changes: impact:operability.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2–3 days + CI.
Assessment: size S -> M, estimate 2–3 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Count answered control-write attempts by key family and validate the split against an independent stand trace.
Finding: Generic HTTP counters see 429 and all 503s. CAS loses the status and groups the key families too broadly.
Remaining work: Start with checkpoint, ref log, manifest, catalog, GC authority and mount-lease families plus an explicitly documented other control-write bucket. Classify the logical CAS key against `CasLayout` with its pool prefix, and carry the optional selected event through write settings and the relevant wrapped S3 requests into the HTTP request. Increment once at the existing 429/503 metric site for marked control-write requests.
Links: CAS-2 constrains new events to a named operator action. The telemetry supports CAS-29.1 and CAS-71.4/CAS-321.3 measurement but need not wait for them.
Owner questions: 1. Should all HTTP 503 responses count to match generic S3 accounting, or should 503 require the modeled `SlowDown` code? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-169
---
<!-- COMMENTS:END -->
