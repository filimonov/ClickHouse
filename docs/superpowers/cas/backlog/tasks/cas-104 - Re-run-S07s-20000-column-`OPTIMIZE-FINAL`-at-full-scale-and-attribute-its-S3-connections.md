---
id: CAS-104
title: Measure stalled merges on very wide tables
status: To Do
assignee: []
created_date: '2026-07-06'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:read-path'
  - 'area:soak'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
dependencies:
  - CAS-74
  - CAS-75
references:
  - utils/ca-soak/scenarios/cards/s06_s08_manifest_parts.py
priority: medium
type: research
ordinal: 142000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Re-run the wide-table merge experiment at full scale.

**Why.** A prior run stalled for over four minutes and lost its mount lease.

**Goal.** Identify the connection source and document a remedy if it still exhausts ports.

**Details.**
- The dates below are historical: later dev/ci S07 rows exist, but a full-scale replay is not established.

- S07's 20,000-column `OPTIMIZE FINAL` stalled in an S3 retry storm caused by ephemeral-port exhaustion. Requests and connections scale with the column count.
No full-scale S07 run has happened since (`utils/ca-soak/scenarios/RUN_HISTORY.md`, last S07 rows dev/ci on 2026-08-31 and 2026-09-01).
Candidate causes are open in u05: 100-request keep-alive rotation and connection resets from over-long read ranges. The 2026-09-25 audit did not cover this workload shape.

- Provenance: BACKLOG/performance.md#scale-findings [wide-part O(columns)] (+ orphaned 2026-08-04 triage duplicate). Verified 2026-09-26 against dd0ed2f263a.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 S07 at full scale completes or fails on HEAD with `DiskConnectionsCreated`, TIME_WAIT count and requests per column recorded
- [ ] #2 If it still exhausts ports, the dominant connection source is named and a fix task is filed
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
Merged from mounts-and-lifecycle.md (#2243 housekeeping, S07 re-rated): the same port-exhaustion condition took the mount lease down and discarded in-flight PartWriteTxns, so S07 is availability class, not cost only.

First recorded: 2026-07-06 (4abf5b743ed, by 'wide-part O')

Merged from u19b-soak (merge into CAS-104): From the soak ledger's wide-part entry (2026-07-06, S07 full, 20000 columns): `OPTIMIZE FINAL` sat at progress 0 for over 4 minutes; the server log showed `Cannot assign requested address` (errno 99) to RustFS, the S3 client at retry attempt 7 of 501, and about 5 PutObject per 5 s. The part itself committed at INSERT; only the merge stalled. Two fix directions CAS-104 does not name: batch the per-column HEAD/GET/PUT of one part, and note that `.bin`, mark files and `primary.idx` always take the blob route regardless of size, so 20000 tiny columns become about 40000 objects (inline-by-size placement is CAS-16). Deployment note to carry into the docs if the re-run still exhausts ports: widen `net.ipv4.ip_local_port_range` and cap S3 connections for very wide tables.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: RUN_HISTORY.md rows for S07 through 2026-11-19 are dev/ci inconclusive manifest-cap runs, no full-scale 20000-column run; deps CAS-74 and CAS-75 still To Do. Changes: none. Pointers stale: task says last S07 rows were 2026-08-31/09-01; newer dev/ci rows exist (to 2026-11-19), none at full scale. Would settle it: whether any full-scale 20000-column run exists outside RUN_HISTORY.md.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the 20,000-column merge experiment is still needed, but current S07 skips, and archived full runs targeted manifest caps.
Size: S -> M (label updated). Estimate: 2–3 working days + stand.
Assessment: size S -> M, estimate 2–3 working days (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: rewrite the task: Specify a dedicated wide-merge experiment with separate insert and merge measurements and a socket-level attribution oracle.
Finding: S07 now skips. Archived full cap attempts do not qualify the Wide merge, and the shared sampler omits connection counters.
Remaining work: Reuse S06's schema/payload helpers in a dedicated opt-in wide-merge profile. Add a small harness test for merge-window boundaries, missing/restarted telemetry and per-column normalization. Prepare committed Wide inputs, require the named merge to start, and record build SHA, topology, effective limits, keepalive, TCP reuse/port range, part and stream counts, merge algorithm, staging and cache settings.
Links: CAS-74 supplies transport methodology. CAS-75 is a listed dependency, useful as a comparison and unnecessary to run the Wide baseline. Contrast with CAS-127's single-fill evidence before opening another fix. CAS-16 covers higher-level blob placement.
Owner questions: 1. Is the July stand configuration available for a faithful replay, or should the current deployment config be the qualification baseline with historical transport settings used only in a comparison arm?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-104
---
<!-- COMMENTS:END -->
