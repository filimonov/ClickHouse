---
id: CAS-335
title: Remove the S3 client test’s loopback timing flake
status: Done
assignee: []
created_date: '2026-10-01 02:34'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - ci
  - tests
  - 'theme:ci-stabilization'
  - 'area:testing'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:plausible'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:half-day'
dependencies: []
priority: low
type: chore
ordinal: 427000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Stabilize the loopback S3 client retry test under host load.

**Why.** The test failed 3/3 under load and passed 10/10 when idle on 2026-10-01.

**Goal.** Remove the timing dependency or make its timeout robust.

**Details.**

Observed 2026-10-01 on the CAS-30 branch gate (gc-request-cuts worktree, HEAD bce54128ca3, diff unrelated to the S3 client): the test failed 3/3 in isolation at load average ~6 with a loopback connect timeout, then passed 10/10 at load 0.4 and in the full rerun. The test's connect timeout is too tight for a loaded host; either widen it or make the scripted server accept before the client connects. Not a CAS defect; a gate-flake class.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 The test passes 20/20 under an artificial load (stress -c 8) or its timing dependency is removed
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
2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (24906279baa5). The test passed 20 of 20 runs with 8 busy loops on the host. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Test still exists: src/IO/S3/tests/gtest_cas_aws_s3_client.cpp (ReadBufferFromS3AttemptSeedCarriesAcrossLocalRetry); no commit touching it since the cherry-pick of #2300; the file has no explicit connect timeout, so the timing knob sits in the shared client or fixture. Changes: area set to testing; size unset -> small (S): find the timeout, widen it or accept before connect; risk set to low; confidence set to plausible; impact:operability; type unset -> chore: test flake fix, no behaviour change. Size: S. Pointers stale: task cites no file path; the test is in src/IO/S3/tests, not src/Disks/tests. Would settle it: Where the loopback connect timeout is set (fixture or S3 client config) and whether any later run still flakes.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 2–4 h + sanitizer lane.
Assessment: size S, estimate 2–4 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Give the loopback fixture explicit bounded timeouts and preserve its exact two-request oracle.
Finding: The socket already listens. The unseeded first attempt uses adaptive 500 ms connect and 200 ms first-byte caps.
Remaining work: In the fixture's `makeTestClient`, set `s3_use_adaptive_timeouts` false and choose explicit bounded connection and request values, starting at 5 s each. Preserve ephemeral ports, the dedicated pool, the exact body, the two scripted requests and both header sequences. Keep SDK retries at zero and two reader attempts. Keep production S3 timeout and retry behavior intact.
Links: CAS-450 tracks disposition. The original gate was on the CAS-30 branch, with no implementation dependency. Suitable for one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-335
---
<!-- COMMENTS:END -->
