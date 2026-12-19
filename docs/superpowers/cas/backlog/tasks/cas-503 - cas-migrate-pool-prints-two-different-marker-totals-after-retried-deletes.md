---
id: CAS-503
title: Make migration marker counts agree
status: Done
assignee: []
created_date: '2026-11-19 10:38'
updated_date: '2026-12-19 00:15'
labels:
  - 'user-impact:low'
  - cas
  - migration
  - tooling
  - 'area:tooling'
  - 'impact:operability'
  - groomed-20261121
  - grooming-20261121-changed
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - 'risk:low'
  - 'confidence:solid'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
dependencies: []
priority: low
type: bug
ordinal: 608000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Migration reports conflicting marker removal totals.

**Example.** One GCS run reported `7402` and `7260` removals for the same step.

**Goal.** Distinguish processed candidates, successful deletions, and markers already absent.

**Details.**

- Real GCS, pool `ca_live_20260904_r2`, migration during a host network outage: the tool printed `M9: 7402 marker(s) removed` and then `M9: 7260 marker(s) removed, 0 left because they changed during the removal`; the summary line has `markers=7402 ... markers_removed=7260 markers_changed=0`.
  The store held 0 markers afterwards, so the work was done; 142 removals are counted in one total and not in the other (probably deletes whose first attempt was unanswered and whose retry found the marker gone).
  Make the two totals agree (count 'already gone' as removed, or print it as its own number).
  Evidence: `tmp/intents/cloud/round2/gcs/ca_live_20260904_r2/A3_migrate.log`.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 5fa575a76deb; not pushed yet. Spec and reviews: tmp/stab/batch-02/.

Already in the tree: the code, the report field and the M9 doc row are present; no pull request needed. Source commit `bc57696e3522` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:09
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Tools/CasMigratePool.cpp:956 meter prints 'M9: N marker(s) removed' and :984 prints a final 'M9: N marker(s) removed, M left' line; both still exist. Changes: area set to tooling; size unset -> trivial (XS): align one counter or print 'already gone' separately; impact:operability; type unset -> bug: two different totals printed for one step. Size: XS. Would settle it: whether the meter at :956 and the final line at :984 read different counters (:956 counts report.markers_read).
---

author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21 (addendum): added risk:low, confidence:solid.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 3.5–5.5 h.
Assessment: size XS -> S, estimate 3.5–5.5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Give the M9 meter a work-progress label and report proved absence separately from successful deletes.
Finding: M9 progress counts page candidates, final counts Removed. Report tested absence separately without changing deletion.
Remaining work: Rename the meter unit to marker candidates processed, or count only canonical candidates and label them processed. Keep `legacy_markers_deleted` as acknowledged `Removed`, and add an M9 absent total for missing HEAD or `Removal::Gone` to `LegacyMarkerRemoval`, `MigratePoolReport`, and both final outputs. Retain current fsck deleted-count semantics.
Links: No prerequisite. CAS-410 concerns the generation switch and CAS-497 covers legacy GC markers left by body deletion; both are adjacent context. This is a self-contained stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-503
---
<!-- COMMENTS:END -->
