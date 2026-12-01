---
id: CAS-607
title: Name the two settings in the mount-lease paragraph of the configuration page
status: To Do
assignee: []
created_date: '2026-12-01 04:06'
labels:
  - 'area:docs'
  - 'risk:low'
  - 'difficulty:low'
  - 'stab-20261201:batch-5'
dependencies: []
priority: low
type: docs
ordinal: 712000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
In `docs/en/antalya/cas/configuration.md`, the paragraph after the settings table starts "Both settings are local." It follows a settings table and does not name the two settings it discusses, so a reader cannot tell which they are. They are `cas_mount_lease_ttl_ms` and `cas_mount_renew_period_ms`. Name them in the first sentence and say what "local" means: each disk reads them from its own configuration, and the pool metadata object `<pool-prefix>/_pool_meta` stores neither.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The first sentence of the paragraph names both settings.
- [ ] #2 The paragraph says that `<pool-prefix>/_pool_meta` stores neither.
- [ ] #3 No other line of the paragraph changes.
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
