---
id: CAS-303
title: "Refresh the issue 2031 audit-to-backlog mapping"
status: To Do
assignee: []
created_date: '2026-09-26 12:37'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:none'
  - 'area:docs'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:plausible'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/issues/2031'
  - docs/superpowers/cas/2031-triage.md
priority: medium
type: chore
ordinal: 382000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Reconcile the findings in issue #2031 with backlog tasks and publish the mapping.

**Why.** A finding mentioned by id is not necessarily covered by a task or supported closure evidence.

**Goal.** Give every open or new finding one primary task or an evidenced closure.

**Details.**
- Issue #2031 is a consolidated static-analysis audit. Its `CAS-NNN` findings use three digits and are unrelated to Backlog.md task ids.
- Its body was rewritten on 2026-08-31 by alsugiliazova. The 88 KB body with 135 ids on 2026-08-24 became 22 KB with 87 ids.
- The sections listed 11 ids closed on #2159, 43 still-open Filimonov-accepted residuals, 3 new ids including CAS-136, 34 adjudicated with no action, and 10 where-to-start ids. CAS-136 was absent from the repo ledger.
- `docs/superpowers/cas/2031-triage.md` predates the rewrite and records verdicts under `## CAS-NNN` headings with `{#cas-nnn}` anchors.
- A first pass on 2026-09-26 found 11 of the 43 still-open ids absent from task text: CAS-005, 006, 009, 017, 020, 029, 046, 050, 055, 065 and 092. It also searched for CAS-004/090/112/114 by keyword.
- The later September reconciliation maps the five named findings to tasks; refresh that mapping and verify publication. Match each finding through its ledger anchor and title.
- Provenance: GitHub reconciliation 2026-09-26 (unit u17) and the #2031 edit history.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Each of the five ids has either a Backlog.md task or a closure note with commit evidence in 2031-triage.md
- [ ] #2 Issue #2031 is updated to match
- [ ] #3 Every id in the 'still open' and 'new this round' sections of #2031 maps to exactly one Backlog.md task (by ledger anchor or title), or has a closure note with commit evidence in 2031-triage.md
- [ ] #4 Every task that covers a #2031 id names it as '2031-triage CAS-NNN' in its description
- [ ] #5 Issue #2031 is updated (or a comment added) to list the CAS task id per finding
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: 2031-triage.md has verdict sections for CAS-004, 090, 112 (anchors #cas-004 etc.) but the task asks for a backlog task or a closure note with commit evidence and an issue #2031 update. Changes: none. Would settle it: state of issue #2031 and whether the ledger sections count as closure notes; not checkable from the worktree.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: all five named mappings exist and the September reconciliation covers the archived issue.
Size: S (unchanged). Estimate: 5–8 h.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Make it a publication and evidence refresh of the existing reconciliation, with one primary record per audit finding.
Finding: September u18 already maps the archived issue. All five named findings have tasks; issue publication remains unverified.
Remaining work: AC3 is substantially drafted. Refresh the 44-row local table against current branch evidence, designate a primary for split findings such as audit CAS-020 → CAS-254 with CAS-300 related, and record closure commits and branch scope in `2031-triage.md`. AC4 is incomplete literally: CAS-144 and CAS-176.1 carry the exact marker in implementation notes, while the criterion calls for descriptions.
Links: Existing owners CAS-144, CAS-304, CAS-305, CAS-306, CAS-176.1 and the u18 reconciliation. No code-task dependency. Backlog maintenance, outside a product stabilization PR.
Owner questions: 1. Should findings with independent child fixes link one primary and related tasks, or should the primary be an umbrella that owns both?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-303
---
<!-- COMMENTS:END -->
