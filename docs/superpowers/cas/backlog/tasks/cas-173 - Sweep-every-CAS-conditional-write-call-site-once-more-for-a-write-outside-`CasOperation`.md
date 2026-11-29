---
id: CAS-173
title: "Audit conditional writes for CAS retry coverage"
status: To Do
assignee: []
created_date: '2026-09-02'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:none'
  - 'area:backend'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:plausible'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasRequests.cpp
documentation:
  - docs/superpowers/cas/2026-09-02-gcs-retry-coverage-audit.md
  - docs/superpowers/cas/2026-09-02-retry-coverage-by-construction.md
priority: low
type: task
ordinal: 226000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Audit production conditional writes and their retry policies.

**Why.** An earlier audit fixed ranked gaps, but did not individually recheck all claimed sites.

**Goal.** Record coverage for every production conditional write and file any remaining gap.

**Details.**
- The 2026-09-02 retry-coverage audit's ranked gaps are closed by `2f4aa25b03c` + `37c9bd4356b` + `d528693ef24` (pool meta `CasPoolMeta.cpp:80,158`, `publishCkpt` `CasRefCkpt.cpp:259`, `Gc::acquireOrRenewLease` `CasGc.cpp:4732`).
- The commit also claims the writer epoch, lease claim, keeper adopt and disk access check moved; those sites were not re-audited one by one. `Gc::pulseHeartbeat` (`CasGc.cpp:4713`) stays `Retry::once()` on purpose (a lost pulse is superseded by the next tick).
- The structural answer is `docs/superpowers/cas/2026-09-02-retry-coverage-by-construction.md` (private virtuals plus a controller-only handle).
- Provenance: BACKLOG/gcs.md#single-attempt-conditional-writes [cas-uncontrolled-conditional-writes] residual and #order item 5. Verified 2026-09-26 against 8b87aa15d21 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every conditional write reachable from production goes through `CasOperation` with a stated retry policy, listed in a short table
- [ ] #2 Any gap found gets its own bug task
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
First recorded: 2026-09-02 (ccf7d4a45c4, by 'cas-uncontrolled-conditional-writes]')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1: many conditional writes now go through op.create/op.write with explicit Retry::once() or other bounds (CasRefLedger.cpp:1319, CasRefCkpt.cpp:172); no per-site policy table found; code moved since the task's line pointers. Changes: none. Size: S. Pointers stale: CasPoolMeta.cpp:80,158, CasRefCkpt.cpp:259, CasGc.cpp:4732 and :4713 are not checked and the code has since moved (Pool/, Gc/ layout). Would settle it: the sweep itself: a list of every conditional-write site with its retry policy.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged: the production entry points are gated, and the review still needs a maintained policy inventory.
Size: S (unchanged). Estimate: 3–5 h + gates.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Record the current write-policy inventory alongside the backend contract and add targeted fault coverage only where the policy needs a stronger oracle.
Finding: Conditional PUT/DELETE require the request capability. Keep a per-family audit, including deliberate once policies.
Remaining work: Keep the audit table alongside the backend contract, with branch-specific rows for legacy marker protocol if the delivery audit includes it. Preserve the outer-loop rules for namespace creation, checkpoint stamp, epoch seal and one-shot advisory writes. Keep the structural capability gate, failed-request propagation and protocol preconditions. No format changes or new fallback are needed.
Links: CAS-81 owns catalog lane coverage. CAS-187 owns what settlement proves. CAS-188 and CAS-343 cover transport work below the controller. The audit and documentation fit one stabilization commit.
Owner questions: 1. Should the maintained inventory cover generation 4 only, or include the 26.6 marker-protocol paths as a separate table?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-173
---
<!-- COMMENTS:END -->
