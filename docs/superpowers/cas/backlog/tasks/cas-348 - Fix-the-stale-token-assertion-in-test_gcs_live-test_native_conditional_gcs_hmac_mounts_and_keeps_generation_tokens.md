---
id: CAS-348
title: Fix the live GCS generation-token assertion
status: Done
assignee: []
created_date: '2026-10-08 06:17'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:none'
  - 'area:gcs'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:ci'
  - 'area:testing'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-low'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'ga-20261122:blocker'
  - 'ga-gate:G5'
dependencies: []
priority: low
type: task
ordinal: 442000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Fix the live GCS test’s generation-token assertion.

**Why.** The test rejects the token format that CAS now emits.

**Goal.** Make the assertion accept valid generation tokens and pass against real GCS.

**Details.**
- The live-GCS test asserts the old `cas_log.token` shape; since 2026-09-05 the column holds `generation:<n>`.
  The test mounts, inserts, merges and drops correctly and fails only on its last assertion.
  Found on 2026-10-08 while running the acceptance of the lease series PR 6 (absence per verb); an A/B with the base classifier fails the same way, so it is pre-existing.
  One-line test fix.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The offline test pins the `generation:<n>` grammar and rejects `etag:` and malformed tokens.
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
2026-12-01: the live GCS run moved to CAS-602; this task now covers the offline grammar test.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 514c27094421; not pushed yet. Spec and reviews: tmp/stab/batch-03/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `926b2241a33c` (source commit `08f67effa953` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (low). Evidence: test exists at tests/integration/test_gcs_live/test.py:1078; helper at :548-555 filters cas_log tokens and checks numeric-domain evidence. Changes: label area:tests -> area:testing. Would settle it: whether _opaque_generation_evidence accepts the `generation:<n>` prefix; needs a live-GCS run or reading that helper.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 3–5 h + live lane.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Fix the shared generation oracle before using the credentialed GCS lanes as release evidence.
Finding: Tagged generations fail the shared check on both releases and HEAD. The fixture accepts a bare zero.
Remaining work: In `_opaque_generation_evidence`, require the full tagged form `generation:[1-9][0-9]*` with ASCII digits. Keep counting every selected token, retain stable digest equality across event kinds, and keep raw values inside the traceback-hidden helper. The intent identity codec has a 20-digit limit (CA/Backend/CasEtag.cpp:46–47,64–70), which can also be asserted in the intent fixture.
Links: Unblocks CAS-172, especially CAS-172.1 and CAS-172.2. CAS-450 explicitly excludes the live gate. No product prerequisite. Suitable for a single stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-348
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б5, gate G5: supported storage and upgrade matrix).
What a user meets: The storage matrix is wider than what is verified. Ceph RGW passes the mount check but does not keep the contract, so a body can be lost under a live reference. GCS has not passed its live gate. Azure is listed as "probably" in the platform table and CAS has no Azure dialect.
Trigger and evidence: Ceph (issue #2868): since 19.2.7 and 20.2.1 the mount check passes, but conditional `DeleteObject` is not atomic in any release (23 of 3,200 races: both requests succeed), and an unconditional `PutObject` racing a delete returns 200 without writing (4 of 3,200). From reading the code: an exact GC delete that coincides with a re-publication of the same body deletes the new body and the reference dangles. `bucket-requirements.md` does not mention Ceph and says the check is the gate. GCS: "implementation complete; release gate pending", the live OAuth and HMAC groups were not run, and the live test is red on the token check (CAS-348).
Workaround today: None recorded. What lifts the item: declare Ceph unsupported and remove Azure from "probably" (Ceph: 0.5 d of docs); for GCS either run the gate or leave it out of GA (2-8 d).
This task's part: The live GCS test is red on a stale token assertion. Other tasks of the item: CAS-172, CAS-172.1, CAS-172.2, CAS-275.
Needs: Just the work.
---
<!-- COMMENTS:END -->
