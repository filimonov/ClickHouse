---
id: CAS-150
title: Log each mount fence and self-remount timeline
status: In Progress
assignee: []
created_date: '2026-07-28'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:low'
  - 'area:mounts'
  - 'area:observability'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - 'origin:soak'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasMountRuntime.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasServerRoot.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2421'
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md
  - docs/superpowers/cas/2026-09-04-gcs-soak-15min.md
priority: low
type: enhancement
ordinal: 193000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Operators cannot reconstruct a mount lease loss from the default server log. They cannot tell how long recovery took.

**Example.** A 7-minute MSan CA-s3 fence window in run `07f8398acddff2c` had no lease lines.

**Goal.** Log the cause and duration of each lease-loss episode, including the start and end of self-remount.

**Details.**
- `deliverMountRenewObservability` in `CA/Pool/CasServerRoot.cpp:336` reports renewal outcomes at Warning, including `fenced after N attempts`. Physical retries at `CasServerRoot.cpp:350-356` are Debug only.
- `CA/Pool/CasPool.cpp:1283-1297` logs each remount attempt and its step. The local fence still needs a cause, such as renewal budget, GC fence-out, or foreign interference. It also needs a remount-begin line and total fence-to-`Live` time.
- Canary audit F28 found no default-level renewal retries. Issue #2421 initially appeared to show a canary lease loss; the correction below identifies the actual cause.
- The real-GCS soak on 2026-09-04 lost a lease during a DNS outage. The remount log did not name DNS.
- The total recovery time informs the fence-window blast-radius design question.
- Provenance: `BACKLOG/mounts-and-lifecycle.md#mount-fence` [fence-window observability], plus the DNS-naming ask of #remount-backoff-no-jitter and the measurement step of [fence-window blast radius]. Verified 2026-09-26 against `b1c34d03479` (`cas-gc-rebuild`) and `0dbbd797792` (`altinity/antalya-26.6`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A lease-loss episode logs, at Information or above, fence armed with its cause, remount begun, and remount complete with the total fence-to-Live time
- [ ] #2 A remount attempt that fails on name resolution says so in its failure line
- [ ] #3 A test forces a fence and a remount and asserts the three lines appear in order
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
First recorded: 2026-07-28 (1605b049a33, by 'fence-window observability')

Correction: issue #2421 was closed on 2026-09-26 as not reproducible. Its one reproduced Code 210 was the soak harness (RustFS at Docker's `nofile` 1024 returned `os error 24` on the renewal), not the canary. The msan fence window and audit F28 evidence stand.

2026-10-08: renewal progress columns are in https://github.com/Altinity/ClickHouse/pull/2513; the pause/resume log lines land with 9b (branch `fix/antalya-26.6/cas-operator-budget-contract`, opens after https://github.com/Altinity/ClickHouse/pull/2517 merges).

2026-11-07 audit: renewal progress columns merged in https://github.com/Altinity/ClickHouse/pull/2513 as c147de3f55e (2026-10-15). Pause/resume log lines are still on an unpushed branch.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: Only per-attempt lines: `CasPool.cpp:1553-1562` ("remount attempt N succeeded/failed at step"), pause warning `CasMountRuntime.cpp:255`. No fence-armed-with-cause line, no remount-begin line, no fence-to-`Live` duration, no DNS wording, no ordered-lines test. Left: All three AC. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: note 2026-11-07: only the renewal progress columns merged (c147de3f55e); pause/resume log lines on an unpushed branch; grep of Pool/*.cpp finds no fence-armed / remount-begin / remount-complete Information lines. Changes: none. Links: status In Progress: last note 2026-11-07, within 30 days. Would settle it: the unpushed 9b branch content: whether it carries the three lines and the DNS wording.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2–3 days.
Assessment: size S -> M, estimate 2–3 days (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: do now: Add a correlated, once-per-loss timeline and preserve the observed DNS cause in the existing failed-attempt result.
Finding: Pause and remount-result logs exist. The one-loss timeline, total recovery duration and DNS retention remain open.
Remaining work: Capture the cause, old epoch and an injected BOOTTIME stamp at the single operational loss transition in `CasMountRuntime`. Use that captured episode in the remount worker, preserving order when the renewal result log races it. Emit fence and begin once, retain the episode across failed attempts, and add elapsed time and new epoch to the existing success line at real `Live` publication.
Links: Unblocks DRAFT-28's timing distribution and can supply CAS-162's soak evidence. Coordinate terminal reasons with CAS-3/CAS-427, and the renewable pause distinction with CAS-298.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-150
---
<!-- COMMENTS:END -->
