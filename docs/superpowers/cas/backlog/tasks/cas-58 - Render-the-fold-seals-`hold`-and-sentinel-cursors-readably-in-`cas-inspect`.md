---
id: CAS-58
title: Show fold hold reasons and never-folded cursors
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-19 00:14'
labels:
  - 'user-impact:low'
  - 'area:tooling'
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
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasInspect.cpp
  - src/Disks/tests/gtest_cas_inspect.cpp
priority: low
type: bug
ordinal: 72000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Fold-seal output omits why a fold is held.

**Example.** A clamped row has no hold reason or offending position.

**Goal.** Show the hold details and identify never-folded cursors.

**Details.**

- `renderRefCoverage` (`CA/Tools/CasInspect.cpp:309-315`) omits `RefCoverage::hold`, which the format requires whenever the life is clamped. A fold-seal dump shows a clamped classification with no reason and no offending position: the one field that says why the fold refuses to advance. `gtest_cas_inspect.cpp` `RendersCoverageClassificationWireWords` builds a `hold` (`:307`) and never asserts it appears. `classification` now renders as a word (`:312`), but a never-folded cursor still renders as `{"writer_epoch":0,"ref_sequence":0}` (`renderRefTxnIdObj`, `:124-129`), so the reader must know the encoding.
- Provenance: BACKLOG/operability-and-introspection.md#cas-inspect-format-coverage-and-hold residuals (a) and (b); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A clamped fold-seal row renders its hold reason and offending position, and the existing test asserts both
- [ ] #2 A zero cursor renders as an explicit never-folded marker rather than two zeros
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `classification` is 2026-06-10 (5624e67d61e); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit f111a868a866 ("Render fold-seal hold and never-folded cursors in cas-inspect"); not pushed yet. Spec and reviews: tmp/stab/batch-01/.

The base already has all 52 added lines of the source commit. Source commit `e89c571a1b6b` on the local branch `work/antalya-26.8/cas-stabilization-small-2` was not taken into https://github.com/Altinity/ClickHouse/pull/3167.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: grep -n 'hold' Tools/CasInspect.cpp returns nothing: renderRefCoverage still omits RefCoverage::hold. Changes: none. Pointers stale: renderRefCoverage :309-315 and renderRefTxnIdObj :124-129 not re-checked by line.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 1.5–2.5 h.
Assessment: size XS -> S, estimate 1.5–2.5 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Render the decoded hold and identify the zero coverage cursor in a small CLI-only patch.
Finding: The seal decodes all four hold fields, then the CLI drops them. Its clamped fixture checks only classification.
Remaining work: In `renderRefCoverage`, add `hold` as a nested object or JSON null. Render its reason through `holdReasonToWord`, its offending position through `renderRefTxnIdObj`, and report both stored retry fields. Add an explicit `never_folded` boolean alongside `last_folded_ref_id`, using exact equality to `RefTxnId{}` to preserve the existing JSON tuple for consumers. Leave the shared ID renderer and durable codecs alone.
Links: No prerequisite or blocker. CAS-57 touches the same inspection module and fixture file but is independent. CAS-60 touches the neighboring offline-tool documentation. Candidate for one stabilization commit.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-58
---
<!-- COMMENTS:END -->
