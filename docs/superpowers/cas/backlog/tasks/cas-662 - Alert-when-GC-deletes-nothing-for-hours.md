---
id: CAS-662
title: Alert when GC deletes nothing for hours
status: To Do
assignee: []
created_date: '2026-12-23 12:50'
updated_date: '2026-12-23 12:50'
labels:
  - 'area:gc'
  - 'area:observability'
dependencies: []
priority: medium
ordinal: 765000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
GC can delete nothing for days while its rounds still report success. No alert covers this, so storage grows unnoticed.

One damaged or held namespace is enough: it closes deletion in the whole pool (CAS-31). The cause can also be a defect or an incomplete reference frontier, not only objects removed outside CAS.

What exists (read at `6402de001b92`):
- The event `CASGCFoldsSuppressed` counts GC folds with deletion disabled.
- `system.cas_gc_log` has `is_deletion_suppressed` and `namespaces_held` in the `RoundFinish` row.
- `utils/cas-monitoring/alerts/cas-alerts-prometheus.yml` and `cas-alerts-operator.yml` have no rule on either. Whether `CasGarbageShareHigh` or `CasOldestGarbageAgeHigh` fires in this state is not checked.

Proposal:
- Add a rule to both files that fires when every fold is suppressed for several hours. A short suppression is normal, so one suppressed round must not fire it.
- Compare suppressed folds with completed rounds, so that an idle or stopped GC does not match. `CasGcStopped` and `CasGcSuccessStale` cover those.
- Add the rule to the alert table in `docs/en/antalya/cas/operations/monitoring.md`: how to find the held namespace and what to do next.

Related: CAS-31 (narrow the suppression), CAS-32 and CAS-56 (repair), CAS-1 (GC health per disk). Source: external fault-injection report, finding 44.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
