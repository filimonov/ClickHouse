---
id: CAS-514
title: >-
  A Ceph RGW pool passes the mount check although the store's conditional delete
  is not atomic, so a live body can be deleted
status: To Do
assignee: []
created_date: '2026-11-22 10:34'
updated_date: '2026-11-22 10:34'
labels:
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
CAS mounts on Ceph RGW (19.2.7, 20.2.1 and later) because the mount probe passes, but the store does not keep the contract CAS relies on. Public issue: https://github.com/Altinity/ClickHouse/issues/2868.

What happens: conditional `DeleteObject` is not atomic in any current RGW release (in 23 of 3,200 races of `DeleteObject(IfMatch=v1)` against `PutObject(v2, IfMatch=v1)` both requests succeed). An unconditional `PutObject` racing a delete of the same key can return 200 without writing (4 of 3,200 rounds). From reading the code: a GC exact delete that coincides with a re-publication of the same body deletes the new body, and the reference dangles. The loss was inferred from the code and the RGW reproduction in the issue; it was not reproduced through CAS.

Trigger: any pool on Ceph RGW with concurrent publish and GC delete of the same body. `bucket-requirements.md` does not mention Ceph and says the mount check is the gate.

Evidence: the reproduction in the issue (stock v20.2.5); the first version of the issue (quoted `If-Match` on `PutObject`) was corrected in a later comment: that part is fixed in Ceph 19.2.7 and 20.2.1. The Ceph tracker issue 80924 concerns a different detail (prefix comparison) that does not affect CAS.

What would close it: a refusal at mount for such a store (a probe that catches the non-atomic conditional delete, or a conditional multipart completion probe, which the issue suggests would catch Squid), or at least listing Ceph RGW as unsupported in `bucket-requirements.md` (0.5 d of documentation).

Not known: whether a probe can catch a race that fires in under 1% of attempts; whether a Ceph fix is coming. Related: CAS-424 (stores without conditional writes), CAS-284.4 (probe for conditional bulk delete).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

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
