---
id: CAS-243
title: >-
  State in `bucket-requirements.md` what may not run on a pool's bucket:
  expiration, Object Lock, storage-class moves, replication, other writers
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-24 20:18'
labels:
  - 'area:docs'
  - 'area:backend'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'ga-20261122:blocker'
  - 'ga-gate:G7'
milestone: m-0
dependencies: []
references:
  - docs/en/antalya/cas/bucket-requirements.md
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.cpp
documentation:
  - docs/en/antalya/cas/bucket-requirements.md
priority: high
type: docs
ordinal: 308000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`docs/en/antalya/cas/bucket-requirements.md` documents versioning and soft delete only; nothing covers lifecycle expiration,
Object Lock / WORM, storage-class transitions or Glacier, and nothing says the prefix is exclusive. CAS cannot detect any of
these without admin access. Pool identity is `pool_id` only, never endpoint or bucket (`ContentAddressedExchange.h:157`;
`CA/Pool/CasPool.cpp:142-146` catches only a foreign `pool_id`), so a replicated copy of the prefix looks like the same pool:
a read-only mount of it fails loud or reads stale, and a writable mount of a replication target, or two-way replication,
corrupts the pool. Settled position: one pool = one bucket+prefix, nothing else writes there, no replication targets it,
no expiration of objects, no Object Lock, no storage-class transitions.
An `AbortIncompleteMultipartUpload` rule is fine and recommended (CAS-119); word the "no lifecycle" rule so it excludes that.

Provenance: BACKLOG/docs-and-cleanup.md#bucket-requirements-lifecycle-worm-glacier (docs half, 2031-triage CAS-012) and #pool-exclusive-prefix-undocumented (2031-triage CAS-032). Priority High: a replicated or shared prefix corrupts a pool and the operator reads this page before the first deployment. Related CAS-119. Verified 2026-09-26 against 6eb16e1cc56.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `bucket-requirements.md` lists the forbidden bucket features and the exclusive-prefix rule, each with what breaks
- [ ] #2 The page says CAS cannot detect these settings and the operator must confirm them
- [ ] #3 The text does not contradict the multipart-cleanup lifecycle recommendation of CAS-119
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
First recorded: 2026-08-21 (a41d42ffe45, by 'bucket-requirements-lifecycle-worm-glacier')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 bucket-requirements.md has no mention of Object Lock, replication, glacier or an exclusive prefix. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 3–5 h.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Add a provisioning checklist for the exclusive pool prefix and the bucket policies operators must verify.
Finding: Both release lines omit the five policy restrictions. The scratch probe cannot certify the pool prefix or bucket policy.
Remaining work: Add an anchored operator-preconditions subsection near the existing bucket policy material. Require one canonical bucket and exclusive, nonoverlapping prefix per pool, writable only through CAS's pool protocol and supported admin operations. Forbid expiration of completed objects, WORM/Object Lock and retention holds affecting the pool, storage-class transitions, and object-store replication into the prefix. Explain the consequence for each.
Links: No prerequisite. Unblocks CAS-244 and DRAFT-42. CAS-245 overlaps outside writers and credential scope, and fits the same small docs commit if its full trust-boundary guidance is reviewed. Preserve CAS-119's multipart recommendation.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-243
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б8, gate G7: documented limits and refused unsupported setups).
What a user meets: The docs do not forbid bucket rules that destroy a pool (expiration, Object Lock, storage-class transition, replication) and do not say that the bucket key is the whole trust boundary. An expiration rule deletes live bodies; Object Lock and class transitions break deletes and reads.
Trigger and evidence: `bucket-requirements.md` lists only versioning, soft delete and incomplete multipart uploads; it has no rule that write access to the prefix gives power over the whole pool. Evidence is from reading the docs and code, not an observed loss.
Workaround today: None; the user learns only after the loss. The fix is 3-5 h of text.
This task's part: States in `bucket-requirements.md` what may not run on the bucket (expiration, Object Lock, storage-class moves, replication, other writers); small, 1 d. Other task of the item: CAS-245.
Needs: Just the work.
---

author: Claude
created: 2026-11-24 20:18
---
Delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit 1a7bd8566c6 'Document what must not run on a CAS pool's bucket and who holds it'). `bucket-requirements.md` lists expiration, Object Lock and retention, storage-class transitions, replication, versioning and other writers with what breaks, says CAS cannot see the bucket policies and the operator verifies them, and keeps the `AbortIncompleteMultipartUpload` rule.
---
<!-- COMMENTS:END -->
