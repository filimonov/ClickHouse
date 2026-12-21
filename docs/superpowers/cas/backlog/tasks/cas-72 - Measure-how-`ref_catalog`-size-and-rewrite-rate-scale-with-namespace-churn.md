---
id: CAS-72
title: Measure catalog growth under namespace churn
status: To Do
assignee:
  - '@filimonov'
created_date: '2026-07-31'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:canary'
  - 'theme:parity'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefCatalog.cpp
  - 'https://github.com/Altinity/ClickHouse/issues/2343'
  - docs/superpowers/cas/umbrella-roadmap.md
documentation:
  - docs/superpowers/cas/umbrella-roadmap.md
priority: low
type: research
ordinal: 97000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Table creation and removal rewrite a shared catalog that can grow with delayed cleanup.

**Why.** A 26.6.4 run grew the catalog from 89 KB to 1.37 MB in 2.5 h.

**Goal.** Measure catalog size and write rate against churn and GC lag, then decide whether redesign is needed.

**Details.**
- Every namespace create or drop rewrites the whole pool-global `cas/ref_catalog` object through `casUpdateImpl` (`R/Pool/CasRefCatalog.cpp:154`).
- If each change rewrites the full body, cost over a workload's lifetime is quadratic in namespace count.
- Measured: the only object class whose write timed out across 11,137 stateless tests was the catalog (41 KB); on the parallel lane it reached 104 KB / 612 entries at 467 conditional PUTs per minute; 137 of 250 S3 timeouts on the CA-s3 lane named this key.
- The otel stand's catalog is 32 KB.
- GC erases completed `Removing` rows (`CatalogLifecycleReconciler`, `CasRefCatalog::deleteCompletedRemovingAtSnapshot`), so size should track live plus un-reclaimed `Removing` rows, not every namespace ever created.
- Unverified.
- Open design constraints if action is needed: creation-only versus read-mints; retry deadline versus contention; sharding must keep single-object GC-snapshot atomicity (sharding was rejected once in `gcs.md` for breaking the atomic ownership index).
- Provenance: BACKLOG/performance.md#ref-catalog-write-hotspot (catalog-growth half; the read-timeout half is implemented in 9a6bcb68aca).
- Verified 2026-09-26 against 59494ebf366 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A report gives catalog bytes and rewrites per minute against namespace churn rate and GC lag on a churn workload
- [ ] #2 The report states whether size is bounded by live rows plus GC lag, and closes the task or names the redesign it needs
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
First recorded: 2026-07-31 (eac244a685e, by 'ref-catalog-write-hotspot')

Issue #2343 (assigned filimonov), re-read 2026-09-25: on 26.6.4 with `background_common_pool_size=32` the attach part-3 failure was an ~80 s RustFS stall (5 s timeout × 13 attempts = the 90 s policy). The catalog grew 89 KB → 1.37 MB in 2.5 h (`Removing` rows pruned only by GC), each namespace birth is 3 GETs + 2 conditional PUTs, and one node lost 6,796 conditional catalog PUTs to 412 during the run.

2026-11-29 measurement input: a regression job loses 10 to 19 thousand conditional writes on data/cas/ref_catalog (about 300 to 440 per minute for an hour in one job), and one CREATE TABLE ON CLUSTER lost 100 in a row before the retry-order fix (tmp/ci-2974/RCA-catalog-100-submissions.md, tmp/ci-2970/metrics/REPORT.md). The new retry order removes the starvation, not the volume.

2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: No report with catalog bytes and rewrites per minute vs churn in `docs/superpowers`. Only indirect evidence: soak finding CT-1 (CREATE latency 137 -> 326 ms from 400 to 10k tables). Left: The measurement report (AC1, AC2). Priority high -> low: what is left is a measurement, a stand run, a test or diagnostics.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: no report on ref_catalog size/rewrite rate vs churn found under docs/superpowers/reports (name search 'catalog'); task text carries the open questions. Changes: removed non-label '>-'; label 'https://github.com/Altinity/ClickHouse/issues/2343' moved to references; label 'docs/superpowers/cas/umbrella-roadmap.md' moved to references. Links: status: assignee @filimonov; no sign of work since 2026-09-28 (task update date). Would settle it: a churn-workload measurement of catalog bytes and rewrites per minute (AC1).
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 1.5–2.5 days.
Assessment: size S -> M, estimate 1.5–2.5 days (bucket 2-3d), complexity medium, risk low, certainty high.
Recommendation: schedule: Measure exact-key writes and row retirement on the intent build, then reuse that baseline for the catalog drain change.
Finding: Archived churn reached 7,670 Removing rows. Exact-key rewrite rate and current recovery under sustained churn remain open.
Remaining work: Extend the historical churn rig or the current soak harness to sample exact-key raw byte length and Creating/Live/Removing rows, record successful births and drops through the workload, and join them by time to catalog removal age and the `pre_fold_ref_drain` phase.
Links: No implementation prerequisite. Supplies CAS-321 stage 1 and CAS-70.3/CAS-71 with a baseline. Reuse CAS-463's load and compare CAS-321.3/CAS-71.4 before and after. CAS-321.5 measures reader cost rather than write rate.
Owner questions: 1. Which deployment churn envelope should be the sign-off target, one local-backed server for the parity baseline or a two-writer S3 pool at the intended production DDL rate?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-72
---
<!-- COMMENTS:END -->
