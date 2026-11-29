---
id: CAS-495
title: "Decide which CAS comment references to remove"
status: To Do
assignee: []
created_date: '2026-11-15 14:38'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - 'area:docs'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:rewrite'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:half-day'
dependencies:
  - CAS-487
priority: low
type: chore
ordinal: 600000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Decide whether to remove invariant and specification references from CAS code comments.

**Why.** The earlier cleanup removed plan and review tags, but the acceptance criterion also covers references it deliberately kept.

**Goal.** Agree on the remaining scope and preserve each comment's explanation.

**Details.**
- This follows CAS-487. The original inventory found 35 lines with plan or review tags and 117 lines with `INV-*` or `spec §` tags in product code.
- Update 2026-11-21: plan and review tags were removed from product files touched by CAS-487 in 97123265e03. The delivered change kept `INV-*` and `spec §` references; 33 files under `ContentAddressed/` still carried them.
- Either sweep other product and test files for plan and review tags only, or also remove the invariant and specification references. Keep each constraint's reason in plain words.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 No plan, review, `INV-*` or `spec §` tag remains in the product files CAS-487 touched
- [ ] #2 Each removed tag left its reason in the comment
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
2026-11-15: done for product files the CAS-487 branch touched (commit 14 of 14): plan and review citations removed from comments, 93 matches to 0; INV-* names and spec section references stay; test files not swept. Close this task when CAS-487 merges, or keep it only for the test files.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. Plan and review tags removed from the touched product files in `97123265e03`. `INV-*` names and spec section references stay; test files are not swept.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: rewrite (medium). Evidence: Task notes: plan/review tags removed from the touched product files in 97123265e03 (merged in 0aa837e942e); INV-* names and spec section references were kept on purpose. cas-pr1: 33 ContentAddressed source files still contain INV-* or `spec §`, which contradicts AC #1 as written. Changes: area set to docs; size unset -> small (S): comment sweep, no behaviour change; risk set to low; confidence set to solid; label needs:decision; type unset -> chore: comment cleanup; priority unset -> low: no priority set; comment hygiene; description: Update paragraph appended. Size: S. Would settle it: Owner choice: are INV-* and `spec §` references acceptable in product comments (AC #1) or must they go. Owner question: Should product comments keep INV-* names and spec section references, or must they be removed too?
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: rewrite -> rewrite (high), unchanged: the merged pass removed a class of citations, while bare labels and deliberately retained invariants still leave AC1 open.
Size: S (unchanged). Estimate: 2–4 h narrow + gates.
Assessment: size S, estimate 2–4 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Track the remaining plan and review labels with CAS-130, and make any removal of named invariants or spec references an explicit owner decision.
Finding: Merged cleanup left bare B2 labels and invariant citations. CAS-130 can own the residual provenance sweep.
Remaining work: Put the residual provenance inventory under CAS-130 and include bare probe names, revision-only and review markers in its scan. Use descriptive terms at all linked call sites, e.g. name the transaction-reduction accounting check by its purpose and keep its refusal criterion. Preserve exact-key coverage, the catalog incarnation cut, seal grammar and the no-throw installation rationale.
Links: CAS-487 supplied the delivered baseline. Its remaining measurement does not block comment work. CAS-130 covers the shared plan/backlog sweep, including test comments. No downstream task is blocked.
Owner questions: 1. Should product comments keep named invariants and identifiable spec citations where the rule is explained locally, or remove every `INV-*` and `spec §` citation in the agreed scope?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-495
---
<!-- COMMENTS:END -->
