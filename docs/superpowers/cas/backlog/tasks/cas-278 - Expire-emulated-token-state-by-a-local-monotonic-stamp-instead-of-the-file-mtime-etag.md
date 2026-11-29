---
id: CAS-278
title: 'Bound local token state without reusing old tokens'
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:medium'
  - 'area:backend'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:2-3d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasObjectStorageBackend.cpp
  - src/Disks/tests/gtest_cas_backend.cpp
priority: low
type: bug
ordinal: 345000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A local CAS pool can retain token state for deleted keys indefinitely.

**Example.** Each deleted key can retain about 100 bytes.

**Goal.** Reclaim state safely without allowing an old token to identify a new object.

**Details.**
- `etagComfortablyInThePast` (`CA/Backend/CasObjectStorageBackend.cpp:391`, used `:462`, `:999`) compares an etag derived from
the file's mtime against the process's `system_clock`. A shared mount or an NTP step can prevent expiry, retaining
about 100 bytes per deleted key; a later recreate mints a disambiguated `etag#N`, still unique and fail-closed. Emulated mode only.
The recorded `queued_at_ns` is a local stamp. A size cap was proposed as a backstop. A monotonic stamp alone is unsafe: a recreated object must not reuse an old token. The 2026-11-22 review also found production 26.8 ETags fail the numeric parser even with healthy clocks. `gtest_cas_backend.cpp:847-919`
has the injectable clock and etag doubles for a failing-first test.

- Provenance: BACKLOG/formats-and-storage.md#emu-token-state-clock-skew-leak (2031-triage CAS-067); verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Expiry uses a local monotonic stamp and preserves fresh incarnation tokens.
- [ ] #2 A skewed-clock gtest verifies safe expiry and recreation.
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
First recorded: 2026-08-21 (b80ba4f80fb, by 'emu-token-state-clock-skew-leak')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 CasObjectStorageBackend.cpp:408 etagComfortablyInThePast still used at :479 and :1004 with the mtime-derived etag. Changes: none. Links: retired by CAS-276 if Mode::Posix lands. Pointers stale: function now at :408, uses at :479 and :1004 (task :391, :462, :999).
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: production 26.8 ETags fail the numeric parser even with healthy clocks, and age alone cannot prove safe token reuse.
Size: S -> M (label updated). Estimate: 2–3 d after identity choice.
Assessment: size S -> M, estimate 2–3 d (bucket 2-3d), complexity medium, risk low -> high, certainty high.
Recommendation: rewrite the task: Separate the steady-clock correction from the requirement to reclaim deleted state without reissuing an old incarnation token.
Finding: Real 26.8 ETags never pass numeric expiry; monotonic age alone can let a recreated object reuse an old token.
Remaining work: Use a local steady clock for the FIFO and its test seam if the queue remains. Reclaim deleted state only after replacement has a guaranteed fresh, restart-stable identity. Prefer a CAS-local identity assigned to each staged control or blob publication and preserved with that complete file, e.g. a publication ID stored in inode metadata, subject to filesystem and existing-pool compatibility qualification.
Links: Coordinate publication identity with CAS-499 and CAS-277. CAS-276 and CAS-276.1 may retire the emulation and its map. Schedule after the local-backend direction is decided. The full identity change needs its own qualification before stabilization.
Owner questions: 1. Should emulated pools gain a restart-stable publication identity with an explicit compatibility plan, or should deleted state remain conservative until CAS-276 replaces this backend?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-278
---
<!-- COMMENTS:END -->
