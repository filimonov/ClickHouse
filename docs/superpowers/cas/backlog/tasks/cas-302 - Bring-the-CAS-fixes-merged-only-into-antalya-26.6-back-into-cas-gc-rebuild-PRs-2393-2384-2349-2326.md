---
id: CAS-302
title: Decide whether to sync old CAS fixes to cas-gc-rebuild
status: Done
assignee: []
created_date: '2026-09-26 12:37'
updated_date: '2026-12-21 18:34'
labels:
  - 'user-impact:none'
  - 'area:ci'
  - 'area:gc'
  - 'confidence:solid'
  - 'origin:review'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:obsolete'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:obsolete'
  - 'deep-20261122:close-obsolete'
  - 'deep-20261122:certainty-medium'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:1h'
milestone: m-8
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2393'
  - 'https://github.com/Altinity/ClickHouse/pull/2384'
  - 'https://github.com/Altinity/ClickHouse/pull/2349'
  - 'https://github.com/Altinity/ClickHouse/pull/2326'
priority: high
type: chore
ordinal: 381000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Decide whether `cas-gc-rebuild` still needs CAS fixes from `antalya-26.6`.

**Why.** The recorded branches drifted, but current delivery uses Antalya release lines.

**Goal.** Resolve the target branch and retain any needed drift check.

**Details.**
- The 2026-09-26 reconciliation found fixes merged into `altinity/antalya-26.6` but not `cas-gc-rebuild`. They were PR #2393, which avoids probing listing keys as JSON; #2384, which caps the RustFS blocking-thread pool on CAS-S3 lanes; #2349; and #2326, a GC scheduler stop/join race tracked as CAS-166.
- Branch drift made several backlog claims true on only one branch. The original request was to merge or cherry-pick the fixes, then check periodically that each CAS-labelled PR on `antalya-26.6` is an ancestor of `cas-gc-rebuild`.
- Provenance: GitHub reconciliation 2026-09-26, unit u17. No backlog task tracked the branch sync.
- The review notes report that the repairs reached the Antalya delivery lines. Confirm whether `cas-gc-rebuild` is still a supported code target before closing this task.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every CAS-labelled PR merged into antalya-26.6 is an ancestor of cas-gc-rebuild (list produced by `gh pr list --label CAS --state merged` and `git merge-base --is-ancestor`)
- [ ] #2 CAS-166 is closed by the same sync
- [ ] #3 A documented one-line check exists that reports the next drift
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
2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): no longer relevant. Evidence: The four fixes are in the 26.8 line: merge commits `08bfad8aa2ab` (#2393), `714fa2d5bc50` (#2384), `71ce71a25043` (#2326), cherry-pick `a10547bddcd7` (#2349), all in the history of `87a4515908ab`. They are NOT ancestors of local `cas-gc-rebuild`, which now carries backlog, specs and docs. Task note: grooming 2026-11-21 and deep study 2026-11-22 both say obsolete. Left: Owner confirmation that `cas-gc-rebuild` is not a code target. AC3 (one-line drift check) could become a 26.6 vs 26.8 task. Closed as not relevant: `cas-gc-rebuild` is no longer a code branch (it carries backlog, specs and the soak harness); CAS code branches from `antalya-26.8`, which has all four fixes.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: obsolete (medium). Evidence: CAS code now ships from antalya-26.6 and its 26.8 port: CAS-436 notes show 26.6 CAS PRs ported to antalya-26.8 (db0431e95cd) and CAS-222 notes show #2349 already on 26.8; the checked 26.8 branch has the MemoryWorker fix (src/Common/MemoryWorker.cpp:583); project history says CAS code branches from antalya, not cas-gc-rebuild. Changes: label needs:decision. Links: superseded in practice by CAS-436 (26.6 to 26.8 port); related CAS-222, CAS-166. Would settle it: owner confirmation that cas-gc-rebuild is no longer a code delivery branch (it still carries specs and docs); AC3 (a one-line drift check) could be kept as a separate small task for 26.6 vs 26.8. Owner question: Is cas-gc-rebuild retired as a code branch, so this sync can be closed?
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: obsolete -> obsolete (medium), unchanged.
Size: S -> XS (label updated). Estimate: 0.5 h.
Assessment: size S -> XS, estimate 0.5 h (bucket 1h), complexity low, risk medium -> low, certainty medium.
Recommendation: close as obsolete: The four repairs are already on both Antalya delivery lines, and the campaign journal assigns `cas-gc-rebuild` the project materials. (no obsolete status exists in this backlog: status unchanged, label only)
Finding: All four fixes are on both Antalya lines. A SHA-only check would misreport the four 26.8 equivalents.
Remaining work: Record the release-line mapping in closure. AC1 fails literally for the named PRs and the full CAS label inventory is unknown. AC2 holds for the delivery lines as in CAS-166. AC3 remains unverified. If release parity needs recurring checks, scope one to 26.6 versus 26.8 and report equivalents, intentional skips and unresolved picks. Use ancestry as a fast path, patch equivalence for clean picks and review for adaptations.
Links: Overlaps CAS-166 and CAS-222; CAS-436 owns the subsequent 26.6-to-26.8 tranche. Related to CAS-223's sanitizer lane budget. No remaining code dependency or stabilization PR candidate.
Owner questions: 1. Is `cas-gc-rebuild` still a supported code target (yes, retain a branch-specific port task / no, close this sync)?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-302
---
<!-- COMMENTS:END -->
