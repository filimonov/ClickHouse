---
id: CAS-275
title: 'Support CAS on Azure Blob Storage'
status: To Do
assignee: []
created_date: '2026-07-13'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:backend'
  - 'complexity:epic'
  - 'risk:high'
  - 'touches:protocol'
  - 'confidence:solid'
  - 'needs:decision'
  - 'impact:cost'
  - roadmap
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:more'
  - 'ga-20261122:blocker'
  - 'ga-gate:G5'
milestone: m-6
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasObjectStorageBackend.cpp
documentation:
  - >-
    docs/superpowers/specs/2026-08-21-cas-object-storage-conditional-operations-proposal.md
priority: medium
type: feature
ordinal: 340000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A CAS disk cannot use Azure Blob Storage today.

**Example.** An operator selecting Azure has no CAS conditional backend.

**Goal.** Support and validate Azure after deciding its release scope.

**Details.**
- A 2026-07-03 report recorded real-store exact-delete and GC validation for AWS S3 and GCS. The later GA review records a pending live GCS gate; Azure CAS has not started. `CA/` has no Azure backend,
only an enum entry in `CA/Primitives/CasTypes.h`. Roadmap §1 lists Azure with azurite under "More backends".
First decide whether to build the provider-neutral conditional-operations layer from
`docs/superpowers/specs/2026-08-21-cas-object-storage-conditional-operations-proposal.md`; the refactor is justified mainly if
Azure is the next backend. Azure needs the same contracts as S3/GCS: conditional create and replace, token-exact delete,
trusted cold LIST (decision-2), mandatory blob HEAD before PUT (decision-1).

- Provenance: BACKLOG/formats-and-storage.md [GATE #1: Azure]; verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The conditional-operations layer decision is recorded
- [ ] #2 A CAS disk on azurite passes the mount capability probe and the CAS integration battery
- [ ] #3 Exact-delete and a GC round are validated on a real Azure account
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
First recorded: 2026-07-13 (45a6c8ee2b6, by 'GATE #1: Azure')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep -i azure under cas-pr1 ContentAddressed/ finds only Backend/CasBackend.h and Primitives/CasTypes.h (enum/mention); no Azure backend implementation. Changes: impact:cost; label roadmap. Size: XL. Owner question: Build the provider-neutral conditional-operations layer first (proposal 2026-08-21) and is Azure the next backend?
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XL (unchanged). Estimate: 18–28 d + account.
Assessment: size XL, estimate 18–28 d (bucket more), complexity high, risk high, certainty high.
Recommendation: needs owner decision: Commit to an Azure Blob release scope before extracting the conditional operations layer or reserving real-account qualification.
Finding: Azure already supplies GET ETags and write conditions. CAS still lacks bounded attempts, write tokens and exact DELETE.
Remaining work: Split into three deliverables. 1. Record the scope and provider-layer decision. If Azure is next, prefer a typed optional provider extension with a lifetime tied to the pinned storage client, after recording a current S3/GCS baseline. Move classification/settings with existing S3/GCS wire behavior intact. Include atomic token GET, profiled LIST and sent/uncertain result semantics now required by CAS. Prove cache/decorator and reload behavior.
Links: No declared dependency. Establish a current GCS baseline before changing the shared path. CAS-284.3 depends on this and CAS-284.1. Leave Azure per-condition batch to that task under decision 7.
Owner questions: 1. Is Azure Blob the next backend, with a typed provider extension as a prerequisite, or should the project defer Azure and keep the current S3/GCS implementation? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-275
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б5, gate G5: supported storage and upgrade matrix).
What a user meets: The storage matrix is wider than what is verified. Ceph RGW passes the mount check but does not keep the contract, so a body can be lost under a live reference. GCS has not passed its live gate. Azure is listed as "probably" in the platform table and CAS has no Azure dialect.
Trigger and evidence: Ceph (issue #2868): since 19.2.7 and 20.2.1 the mount check passes, but conditional `DeleteObject` is not atomic in any release (23 of 3,200 races: both requests succeed), and an unconditional `PutObject` racing a delete returns 200 without writing (4 of 3,200). From reading the code: an exact GC delete that coincides with a re-publication of the same body deletes the new body and the reference dangles. `bucket-requirements.md` does not mention Ceph and says the check is the gate. GCS: "implementation complete; release gate pending", the live OAuth and HMAC groups were not run, and the live test is red on the token check (CAS-348).
Workaround today: None recorded. What lifts the item: declare Ceph unsupported and remove Azure from "probably" (Ceph: 0.5 d of docs); for GCS either run the gate or leave it out of GA (2-8 d).
This task's part: Azure: the platform table says "probably" and there is no CAS Azure dialect; the GA assessment lifts the item by removing Azure from "probably". Other tasks of the item: CAS-172, CAS-172.1, CAS-172.2, CAS-348.
Needs: Owner decision: whether Azure is in the GA matrix.
---
<!-- COMMENTS:END -->
