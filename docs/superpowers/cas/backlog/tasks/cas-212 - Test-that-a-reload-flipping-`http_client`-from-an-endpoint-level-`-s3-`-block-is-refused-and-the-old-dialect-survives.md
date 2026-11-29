---
id: CAS-212
title: "Test endpoint-level reload protection for the token dialect"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - 'area:gcs'
  - 'area:testing'
  - 'touches:protocol'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
milestone: m-8
dependencies: []
references:
  - tests/integration/test_cas_gcs/test.py
  - tests/integration/test_cas_gcs/gcs_mocks/server.py
  - src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp
priority: medium
type: task
ordinal: 269000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Test that endpoint-level `http_client` changes cannot flip a mounted CAS disk’s token dialect.

**Why.** Existing coverage changes the disk-level setting and does not prove that endpoint-level changes are rejected.

**Goal.** Verify that a rejected reload leaves the original request dialect in use.

**Details.**
- The token-dialect pin is checked in `S3ObjectStorage::applyNewSettings` against the fully merged settings (previously `src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp:1113`, check at `:1159-1161`; now `S3ObjectStorage.cpp:1225-1246`).
  The only test, `test_a_reload_that_would_flip_the_token_dialect_is_refused` (`tests/integration/test_cas_gcs/test.py:1362`), flips the disk-level key, which a disk-section-only guard would also refuse; its docstring says so. A dialect flip leaves persisted tokens uncomparable.
  Prerequisite: the fake GCS mints numeric ETags and rejects a numeric `If-Match` as "a generation, not an ETag" (`gcs_mocks/server.py:365`), so it needs a second, non-numeric ETag shape kept apart from the generation domain.
  An absent key is not a flip: settings merge through `updateIfChanged`, so only an explicitly different value flips the dialect.

- Provenance: BACKLOG/testing-and-ci.md#gcs-endpoint-level-reload-regression; verified 2026-09-26 against 8b87aa15d21 and 8d62c314ec1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The fake GCS can host an ETag-dialect mount with non-numeric ETags
- [ ] #2 A CAS disk with no disk-level `http_client` is refused a reload that sets a different one in an endpoint-level block
- [ ] #3 A write after the refused reload shows `If-None-Match` on the wire and no `x-goog-if-generation-match` anywhere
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
First recorded: 2026-08-21 (43b918b4ed6, by 'gcs-endpoint-level-reload-regression')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:25
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 tests/integration/test_cas_gcs/test.py:1412-1432 docstring still states the test flips only the disk-level http_client and the second ETag shape prerequisite is 'deliberately not done'. Changes: none. Pointers stale: test.py:1362 (now :1412).
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the fake already mints disjoint ETags, and the normal reload orders disk updates before refreshing cached endpoint settings.
Size: S -> M (label updated). Estimate: 10–16 h.
Assessment: size S -> M, estimate 10–16 h (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Fix the endpoint-settings input to configured-disk reload and qualify the first changed-config application with a wire regression.
Finding: The fake already mints nonnumeric ETags. With a warm map, disk reload sees endpoint settings from the previous config.
Remaining work: Supply the configured disk's S3 reload with endpoint settings parsed from the incoming configuration before the pin check. Prefer using the existing endpoint parser and shared reload plumbing with a narrowly scoped candidate snapshot for disk application. A global refresh before disk updates is smaller but publishes the new map to unrelated consumers even when the disk update throws.
Links: No declared prerequisites. Related to the test discrimination work in `docs/superpowers/cas/PM-BACKLOG.md:130`. The regression can accompany the reload fix in one commit. Shared reload changes make it a poor standalone stabilization pick.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-212
---
<!-- COMMENTS:END -->
