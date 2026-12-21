---
id: CAS-146
title: Account for manifest writes on the current deployment
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:none'
  - 'area:write-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:otel-demo-audit'
  - 'origin:canary'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-2
dependencies: []
documentation:
  - docs/superpowers/reports/2026-09-25-otel-demo-cas-s3-budget-audit.md#f8
  - >-
    docs/superpowers/specs/2026-09-25-cas-gc-rounds-in-minutes-design.md#verification-items
priority: low
type: research
ordinal: 188000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** A canary produced more manifest writes than the audit could explain.

**Why.** One replica showed 592,000 writes per day against 388,000 initially accounted for.

**Goal.** Reconcile current writes by cause and investigate any remaining excess.

**Details.**
- The historical removal flow likely explains much of the excess: the 2026-09-30 sample recorded two publishes per removed part. It does not establish the original single-replica 5% reconciliation. Current ordinary removal skips that flow; see `CAS-83`. Join `manifest_put` to `build_publish` by manifest identity; do not count both events as separate bodies. Measure one stable UTC day per host and record build, restarts and logging settings.
- Historical record, as originally reported; current corrections are above:

`CASManifestPut` is 592k/day on one otel.demo replica, against 197k parts written plus 191k `delete_tmp` repoints = 388k.
The other ~200k/day are unattributed: about one extra manifest PUT per part publish. Candidates: a staged body plus a
promoted body per publish, or `tmp_` parts that never commit. F31 plans a publish with exactly one manifest PUT,
so an unexplained second one changes that plan's arithmetic.
Method from the audit: group `cas_log` `manifest_put` events by `ref_name` pattern.

Provenance: BACKLOG/gc.md#otel-demo-s3-budget-audit-2026-09-25 (F8, one of the nine findings not threaded elsewhere). Related: u11-refproto:#part-publish-zero-gets, CAS-83. Verified 2026-09-26: no unit or BACKLOG file carries F8.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Reconcile daily manifest `PUT`s by cause against `CASManifestPut` within 5% on the stand.
- [ ] #2 File a follow-up or record an expected explanation for every other cause.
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
First recorded: 2026-09-26 (83949645ce7, by 'audit F8')

2026-09-30, likely answer. otel.demo (26.6.4.20001.altinityantalya), `system.cas_log` of both replicas, 6 hours before 2026-09-30 13:40 UTC: besides the 50,774 `ref_repoint` events there are 101,548 `build_publish` events on `delete_tmp_*` refs, two per removed part (the rename to `delete_tmp_<part>` publishes a new manifest, then the removal marks publish another through a repoint). That is about 406k manifest PUTs per day from the removal flow against about 204k real part publishes. The trace of one part is in the notes of CAS-83. Check against `system.blob_storage_log` before closing.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: No reconciliation anywhere in the repo or task notes. Premise changed: `CASManifestPut` is gone (`git grep` in `src`/`docs/en`: no hit); counted now as `cas_requests_total{object="manifest",request="put"}` (PR 3122, `12839ffad898`). Removal path no longer double-publishes (CAS-83). Left: A same-window per-cause split on a deployed 26.8 build against `cas_requests_total`. Rewrite AC1 to the new counter. Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: task note 2026-09-30 gives a likely answer (two build_publish per removed part on delete_tmp_ refs, ~406k PUTs/day) but the AC1 split summing within 5% is not recorded. Changes: none. Links: related CAS-83, CAS-176. Would settle it: the cas_log split per cause summing to CASManifestPut within 5% (and the blob_storage_log cross-check the note asks for); the stand now runs 26.6, where 26.8's Move rename (see CAS-83) changes the an….
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the old removal rename accounts for the likely historical excess, and ordinary removal skips that whole path on both current release lines.
Size: S (unchanged). Estimate: 5–8 h + observation.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Record the historical cause and retain a same-window reconciliation on the deployed build, with a separate historical replay only if the original 5% acceptance is still required.
Finding: Old cleanup staged two manifests. Both current lines drop directly. A same-host, same-window 5% reconciliation is open.
Remaining work: Measure one stable UTC day per host on the deployed build, recording build identity, restarts and active log settings. Sum `ProfileEvent_CASManifestPut` deltas (`src/Interpreters/MetricLog.cpp:89–100`) and join manifest audit rows to promotion by host, disk/pool, namespace and manifest id with a boundary buffer. Partition by publish, removal rename, removal repoint, other mutation/republication and unpromoted or unresolved.
Links: CAS-83 delivered the direct drop and owns post-change removal rates. CAS-176 and CAS-487 overlap on the common publish request budget. No code prerequisite or stabilization patch identified.
Owner questions: 1. Does closure require recovering the September single-replica window, or can the historical finding and a reconciliation on the current deployed build satisfy the rewritten acceptance?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-146
---
<!-- COMMENTS:END -->
