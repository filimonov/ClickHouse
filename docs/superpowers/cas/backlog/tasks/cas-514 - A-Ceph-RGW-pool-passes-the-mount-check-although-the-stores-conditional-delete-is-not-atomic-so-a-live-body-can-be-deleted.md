---
id: CAS-514
title: Reject unsafe Ceph RGW stores or document the risk
status: To Do
assignee: []
created_date: '2026-11-22 10:34'
updated_date: '2026-12-23 00:12'
labels:
  - 'user-impact:medium'
  - bug
  - 'impact:data-loss'
  - 'origin:issue'
  - 'area:backend'
  - 'needs:decision'
  - 'ga-20261122:blocker'
  - 'ga-gate:G5'
dependencies: []
priority: high
ordinal: 619000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** CAS can mount on Ceph RGW even when its deletes are not atomic. A garbage collection race could delete a live blob.

**Example.** On stock Ceph RGW `20.2.5`, competing conditional writes and deletes both succeeded in 23 of 3,200 races.

**Goal.** Refuse unsafe stores at mount, or explicitly document that Ceph RGW is unsupported.

**Details.**
- CAS mounts on Ceph RGW `19.2.7`, `20.2.1` and later. See https://github.com/Altinity/ClickHouse/issues/2868.
- The issue reports that conditional `DeleteObject` is not atomic in the RGW releases examined. In 23 of 3,200 races, both `DeleteObject(IfMatch=v1)` and `PutObject(v2, IfMatch=v1)` succeeded.
- An unconditional `PutObject` racing a delete returned 200 without writing in 4 of 3,200 rounds.
- Code review suggests that a GC exact delete can remove a newly republished body and leave a dangling reference. The loss was not reproduced through CAS.
- The trigger is a pool on Ceph RGW with concurrent publication and GC deletion of the same body. `bucket-requirements.md` does not mention Ceph. It describes the mount capability check and its limits.
- The issue initially quoted an `If-Match` problem on `PutObject`; a later comment corrected it. That problem was fixed in Ceph `19.2.7` and `20.2.1`.
- Ceph tracker issue 80924 concerns prefix comparison, a separate detail that does not affect CAS.
- Options include a probe for non-atomic conditional delete or a conditional multipart completion probe. The issue suggests the latter would catch Squid. Listing Ceph RGW as unsupported in `bucket-requirements.md` was estimated at 0.5 d.
- It is unknown whether a probe can reliably catch a race occurring in under 1% of attempts, or whether Ceph will fix it. Related: CAS-424 and CAS-284.4.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
Owner decision 2026-12-23: Ceph RGW is documented as unsupported.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б5, gap: Ceph RGW, gate G5: supported storage and upgrade matrix).
What a user meets: A pool on Ceph RGW mounts normally, but under a race between a GC delete and a re-publication of the same body the new body can be deleted and a live reference dangles.
Trigger and evidence: Observed in the RGW reproduction in issue #2868 (https://github.com/Altinity/ClickHouse/issues/2868): 23 of 3,200 races where both requests succeed, 4 of 3,200 lost unconditional writes. The loss through CAS is inferred from reading the code, not reproduced.
Workaround today: None recorded; what lifts it is declaring Ceph RGW unsupported (0.5 d of docs) or a probe that refuses the mount.
This task's part: This task is the gap: no task covered Ceph RGW. Other tasks of the item: CAS-172, CAS-172.1, CAS-172.2, CAS-348, CAS-275.
Needs: Owner decision: the composition of the GA storage matrix, then the work.
---
<!-- COMMENTS:END -->
