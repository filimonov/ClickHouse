---
id: CAS-492
title: Share the ref-log durable-write transitions
status: To Do
assignee: []
created_date: '2026-11-15 14:38'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:none'
  - 'area:ref-ledger'
  - 'complexity:medium'
  - 'risk:high'
  - 'confidence:plausible'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:1w'
dependencies:
  - CAS-487
priority: low
type: chore
ordinal: 597000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The ref-log code repeats durable-write transitions in several places.

**Why.** A lane tombstone and an append each implement arming and conflict handling.

**Goal.** Share the transitions without changing behavior.

**Details.**
- `ensureEpochOpenForAppend` re-implements the arming, wedge, conflict adjudication and install steps of `commitRefChunk`. `resolveWedgeOnce` holds a third copy of the occupant verdicts. The copies agree today. Merge them into one durable-write window, with no behaviour change. Follow-up of CAS-487.
<!-- SECTION:DESCRIPTION:END -->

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
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 Pool/CasRefLedger.h:1344 ensureEpochOpenForAppend and :1380 resolveWedgeOnce both exist beside commitRefChunk; I did not diff the three copies. Changes: area set to ref-ledger; size unset -> medium (M): refactor of the durable-write path under GC-safety care; risk set to high; confidence set to plausible; type unset -> chore: duplicate removal, no behaviour change; priority unset -> low: no priority set; refactor. Size: M. Links: Treat with CAS-493 as one refactor (note on CAS-493). Would settle it: Whether the three copies still duplicate arming, wedge and install steps.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 19–29 h.
Assessment: size M, estimate 19–29 h (bucket 1w), complexity high, risk high, certainty high.
Recommendation: schedule: Extract the common lane transitions in a dedicated ref-ledger change with tests that pin the three callers' current outcomes.
Finding: Share guarded installation first. Transient decode failure currently wedges, faults, or propagates depending on the entry.
Remaining work: Start with the allocation-free install and attempt handoff in `CasRefLedger`, including the prepared candidate's base check and existing post-install accounting and overlay lifetime. Share typed observations from the create and exact-slot classifier, then factor the common arming and failure transitions while leaving the caller-specific decision explicit.
Links: CAS-487's delivered ref-chain work supplies the prerequisite. Its remaining performance measurements are independent. CAS-493 shares the protocol surface and can follow as a separate commit with its own read-path proof.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-492
---
<!-- COMMENTS:END -->
