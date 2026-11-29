---
id: CAS-398
title: 'Decide adaptive timeouts for control requests'
status: To Do
assignee: []
created_date: '2026-10-15 11:41'
updated_date: '2026-11-27 00:30'
labels:
  - 'user-impact:medium'
  - 'area:backend'
  - 'area:upstream'
  - 'needs:decision'
  - 'complexity:small'
  - 'risk:low'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
dependencies: []
priority: low
type: design
ordinal: 496000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Some CAS control requests use short adaptive first-attempt timeouts.

**Why.** A slow first response can time out and trigger another attempt.

**Goal.** Decide and document the timeout policy.

**Details.**
- Control-plane single-attempt clones still run under short adaptive first-attempt timeouts, the same class #2555 fixes for blobs. Two overlapping knobs result: the `SingleAttempt` retry profile and the new creation flag, with different verb scope and a second clone when both are set. Either disable adaptive timeouts for every clone (might simplify the clone-key tuple and the `hasSingleAttemptClientForTest` edit; the previously named `configured_timeouts` identifier was not found in the current S3 sources) or document why control-plane keeps them.

- Source: review of https://github.com/Altinity/ClickHouse/pull/2555 (tmp/pr2555/REPORT.md).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Decision recorded; code or docs match it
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
2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 adds integration tests that depend on this decision: `tests/integration/test_cas_request_window/configs/storage_conf_stop.xml` and `storage_conf_gc.xml` set `use_adaptive_timeouts` to false, so a first attempt the fault proxy holds gets the full attempt timeout instead of a short adaptive one. A first-attempt fuse timeout is still reissued at once (`Retry::attempt_spacing_ms` doc). Whatever this task decides, keep those configs consistent with it.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1: hasSingleAttemptClientForTest(request_timeout_ms, connect_timeout_cap_ms) still keys clones by timeout pair (S3ObjectStorage.h:227, .cpp:1344); no decision recorded in the task. Changes: type unset -> design: the task asks for a decision. Pointers stale: configured_timeouts not found in cas-pr1 src/Disks or src/IO/S3. Would settle it: owner decision, and whether configured_timeouts (named in the task) still exists: grep finds no such identifier in src/Disks or src/IO/S3. Owner question: Disable adaptive first-attempt timeouts for every single-attempt clone, or keep them for the control plane and document why?
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 3–5 h decision/docs.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: needs owner decision: Ratify and document the current split, with a separate review of one-shot control operations that still use adaptive caps.
Finding: Retryable control clones keep adaptive caps. Blob creation and the 26.8 bucket-versioning probe use full configured timeouts.
Remaining work: Record the split and explain configured envelope versus effective first-attempt caps in `architecture/backend.md` and `configuration.md`. Explicitly document the bucket-versioning exception and the role of CAS attempt numbering. Compare useful replies above the adaptive cap, settle reads and reissues, and lease interruption with both policies for the control operations the owner wants to tune.
Links: CAS-335 overlaps adaptive fixture behavior. CAS-343 owns the full transport deadline. CAS-23 covers the separate shared slowdown state, and CAS-397 covers blob multipart sub-requests. No prerequisite for documenting current behavior.
Owner questions: 1. Keep adaptive caps for numbered control-plane retries with explicit full-timeout exceptions for qualified one-shot calls, or disable adaptive caps for every single-attempt clone?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-398
---
<!-- COMMENTS:END -->
