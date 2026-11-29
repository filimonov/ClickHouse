---
id: CAS-172
title: "Qualify the remaining real GCS release scenarios"
status: To Do
assignee: []
created_date: '2026-09-02'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:none'
  - 'area:gcs'
  - 'area:testing'
  - 'confidence:solid'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:blocker'
  - 'ga-gate:G5'
milestone: m-6
dependencies: []
references:
  - tests/integration/test_gcs_live/test.py
documentation:
  - >-
    docs/superpowers/cas/2026-08-22-unconditional-blob-publication-live-results.md
  - docs/superpowers/cas/2026-09-02-gcs-live-validation-ledger.md
priority: medium
type: task
ordinal: 222000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Run or explicitly remove the remaining real Google Cloud Storage (GCS) release checks.

**Why.** Some supported authentication and failure scenarios lack live-provider evidence.

**Goal.** Record a pass or a reason for excluding each scenario.

**Details.**
- What holds on real GCS (binary of 2026-09-02, `gcs_hmac`): `tests/integration/test_gcs_live` 13 passed, 0 failed in four runs; two replicas survived a ten-minute connect-timeout storm; the mount refuses a versioned bucket (`bd4cfc8d76f`).
  What has never run against real Google: the 10 `gcp_oauth` cases, the 4 TLS-ambiguity arms, the `test_storage_s3` lane, and the unconditional-blob-publication live scenarios (all 25 credentialed cases skipped in the 2026-08-22 results).
  Control contract: `docs/superpowers/cas/2026-08-22-unconditional-blob-publication-live-results.md`.

- Provenance: BACKLOG/gcs.md#gate [gcs-live-gate-oauth-and-ambiguity] and #gcs-conditional-overwrite-rethink (evidence residue); #order item 4. Verified 2026-09-26 against 8b87aa15d21.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every subtask is Done, and the live-results document states a pass or a descoping reason for each arm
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
First recorded: 2026-09-02 (9f87032fde6, by 'gcs-live-gate-oauth-and-ambiguity')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: docs/superpowers/cas/2026-09-02-gcs-live-validation-ledger.md:18-19,:42-43 (file last modified 2026-09-26): gcp_oauth groups skip for lack of credentials, ambiguity arms need a TLS-terminating fault driver; children CAS-172.1, .2, .3 are the open work. Changes: none. Would settle it: status of children CAS-172.1/.2/.3 (separate tasks). Owner question: Run the gcp_oauth and TLS-ambiguity arms against real GCS (needs credentials and the fault driver) or descope them with a stated reason?
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M -> L (label updated). Estimate: 2–3 days or 5–8 with TLS.
Assessment: size M -> L, estimate 2–3 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: needs owner decision: Confirm the required live authentication and fault arms for the target release, then qualify that exact build.
Finding: September proved 11 HMAC provider cases. HEAD rejects its own generation log format, and OAuth/TLS remain unqualified.
Remaining work: Fix the shared generation helper and extend its hidden-frame regression to accept a positive prefixed generation and refuse ETag, zero and malformed inputs. For CAS-172.1, run HMAC and OAuth provider cases on the candidate, preferably first without the proxy, and record exact pytest node outcomes by auth and source SHA. Verify bucket prerequisites on the designated test bucket.
Links: CAS-172.1/.2/.3 close the parent, CAS-348 should precede the credentialed lanes, and DRAFT-33 needs explicit keep/drop decisions for discovery and signed extra headers. CAS-71.3/CAS-169 share live traffic diagnostics.
Owner questions: 1. Which release build(s) must be certified, and is an authorized OAuth source available for the test bucket or should OAuth remain out of release scope? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-172
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б5, gate G5: supported storage and upgrade matrix).
What a user meets: The storage matrix is wider than what is verified. Ceph RGW passes the mount check but does not keep the contract, so a body can be lost under a live reference. GCS has not passed its live gate. Azure is listed as "probably" in the platform table and CAS has no Azure dialect.
Trigger and evidence: Ceph (issue #2868): since 19.2.7 and 20.2.1 the mount check passes, but conditional `DeleteObject` is not atomic in any release (23 of 3,200 races: both requests succeed), and an unconditional `PutObject` racing a delete returns 200 without writing (4 of 3,200). From reading the code: an exact GC delete that coincides with a re-publication of the same body deletes the new body and the reference dangles. `bucket-requirements.md` does not mention Ceph and says the check is the gate. GCS: "implementation complete; release gate pending", the live OAuth and HMAC groups were not run, and the live test is red on the token check (CAS-348).
Workaround today: None recorded. What lifts the item: declare Ceph unsupported and remove Azure from "probably" (Ceph: 0.5 d of docs); for GCS either run the gate or leave it out of GA (2-8 d).
This task's part: The GCS live gate: run or descope every unrun arm; the GA assessment sizes GCS at 2-8 d. Other tasks of the item: CAS-172.1, CAS-172.2, CAS-348, CAS-275, and the Ceph task created in this review.
Needs: Owner decision: the composition of the GA storage matrix.
---
<!-- COMMENTS:END -->
