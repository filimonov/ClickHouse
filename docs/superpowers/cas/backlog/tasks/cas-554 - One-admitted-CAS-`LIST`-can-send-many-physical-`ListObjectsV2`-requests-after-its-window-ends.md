---
id: CAS-554
title: Bound each physical request in a CAS listing
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
updated_date: '2026-12-23 00:01'
labels:
  - 'user-impact:low'
  - 'area:backend'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r4-sol.md
priority: low
type: bug
ordinal: 659000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A CAS listing can keep sending store requests after its request window ends.

**Example.** With `list_object_keys_size = 1`, one admitted page can send about 1000 requests. At 200 ms each, later requests start after 120 s.

**Goal.** Enforce the admission bound before each physical page and preserve the continuation.

**Details.**
- The CAS backend's listing (`Backend/CasObjectStorageBackend.cpp`) fills one CAS page of up to 1000 keys through the object storage iterator (`S3ObjectStorage`, `ObjectStorageIteratorAsync`), which sends as many `ListObjectsV2` requests as `list_object_keys_size` requires. The request engine checks admission once per CAS page. With `list_object_keys_size = 1` one admitted page can send about 1000 physical requests; at 200 ms each the later ones start after the 120 s default window, and past a lease or `cas-fsck` deadline.
- Consequence: work continues after its admission expired. Needs an unusual `list_object_keys_size`.
- Exists before PR 2970; the PR does not touch it.
- Fix direction: send one physical page per engine admission, or check the same bound and fence before each physical page. Keep the continuation state and never report a cut-off as the end of the listing.
- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r4-sol.md` (finding 1).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 With `list_object_keys_size = 1` a CAS listing sends no physical `ListObjectsV2` request after its admission bound (gtest or integration test)
- [ ] #2 A listing cut off by its bound resumes from its continuation and is never reported as complete
<!-- AC:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
Related: CAS-660, a failed listing of deletion intents fails every GC round, so nothing is deleted in the pool.
<!-- SECTION:NOTES:END -->
