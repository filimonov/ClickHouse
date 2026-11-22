---
id: CAS-161
title: >-
  Map `CLOCK_BOOTTIME` per platform in `base/base/time.h` so CAS builds on
  Darwin
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 01:00'
labels:
  - 'area:mounts'
  - 'touches:upstream-code'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - quick-win
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1d'
milestone: m-4
dependencies: []
references:
  - base/base/time.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasMountRuntime.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasServerRoot.cpp
priority: low
type: chore
ordinal: 207000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Two unconditional `clock_gettime(CLOCK_BOOTTIME, ...)` reads (`CA/Pool/CasMountRuntime.cpp:78`, `CA/Pool/CasServerRoot.cpp:95`)
compile everywhere because `dbms` sources are not `OS_LINUX`-guarded. `CLOCK_BOOTTIME` is Linux-only; FreeBSD aliases it to
`CLOCK_UPTIME`, Darwin has no drop-in (`CLOCK_UPTIME_RAW` excludes sleep). Compile error on Darwin, zero runtime exposure.
Fix: extend the existing `CLOCK_MONOTONIC_COARSE` shim in `base/base/time.h` with a `CLOCK_BOOTTIME` mapping and note that
Darwin's substitute weakens, not breaks, the suspend argument (`CasMountRuntime.h:125`). Roadmap §5 "Portability".

Provenance: BACKLOG/mounts-and-lifecycle.md#boottime-not-portable; verified 2026-09-26 against b1c34d03479 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A Darwin build compiles the CAS mount code
- [ ] #2 Linux behaviour is unchanged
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
First recorded: 2026-08-21 (b03f1c765f8, by 'boottime-not-portable')

2031-triage CAS-092: the only surviving half of the audit finding; 'different clocks for fence and request' stays refuted.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: clock_gettime(CLOCK_BOOTTIME) still at Pool/CasMountRuntime.cpp:81 and Pool/CasServerRoot.cpp:98; base/base/time.h has no CLOCK_BOOTTIME mapping. Changes: label quick-win. Size: XS. Pointers stale: CasMountRuntime.cpp:78 is now :81; CasServerRoot.cpp:95 is now :98; CA/ prefix means ContentAddressed/..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 4–7 h + platform gates.
Assessment: size XS -> S, estimate 4–7 h (bucket 1d), complexity medium, risk low -> medium, certainty high.
Recommendation: stabilization PR: Use one suspend-inclusive clock for renewals, admission and request deadlines, and qualify it on Darwin.
Finding: Three default clock readers need one suspend-inclusive domain. Two currently ignore clock read failure.
Remaining work: Confirm Darwin's continuous-time clock against the deployment SDK and on a host. Prefer a narrowly named platform clock constant or CAS helper shared by the three users, with Darwin's suspend-inclusive `CLOCK_MONOTONIC_RAW` if confirmed and Linux still using `CLOCK_BOOTTIME`. Keep FreeBSD's native clock only after confirming the alias and sleep semantics for its supported SDK. Avoid a generic uptime or wall-clock substitution.
Links: No prerequisite or dependent task named. CAS-160 is adjacent fence cleanup and independent. One stabilization commit is suitable once the platform clock and failure behavior are established.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-161
---
<!-- COMMENTS:END -->
