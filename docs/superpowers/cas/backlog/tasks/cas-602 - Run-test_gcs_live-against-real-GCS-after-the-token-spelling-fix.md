---
id: CAS-602
title: Run test_gcs_live against real GCS after the token spelling fix
status: To Do
assignee: []
created_date: '2026-11-30 23:09'
labels:
  - 'user-impact:none'
  - 'area:gcs'
  - 'area:testing'
  - 'risk:low'
  - 'needs:measurement'
dependencies:
  - CAS-348
priority: low
ordinal: 707000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Run `test_gcs_live` against a real GCS bucket.

**Why.** CAS-348 changed the token check to the `generation:<n>` spelling and pinned it offline. Only a real bucket shows that every object row of a live run matches.

**Goal.** Run the live test with the `ci/local.env` credentials and fix any row that fails the grammar.

**Details.**
- Split from CAS-348 on 2026-12-01 (that task keeps: the offline test pins the `generation:<n>` grammar and rejects `etag:` and malformed tokens).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The live test passes against real GCS with `ci/local.env` credentials
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
