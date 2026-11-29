---
id: CAS-456
title: "Decide how to prevent a late namespace create from returning"
status: To Do
assignee: []
created_date: '2026-11-11 17:18'
updated_date: '2026-11-22 10:34'
labels:
  - 'user-impact:medium'
  - 'area:ref-catalog'
  - 'origin:review'
  - 'risk:low'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:medium'
  - 'estimate:1d'
  - 'ga-20261122:unproven'
  - 'ga-gate:G1'
dependencies:
  - CAS-368
priority: low
type: bug
ordinal: 560000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A delayed object-store request can revive a namespace after it was removed. Ref writes can then be refused.

**Example.** A delayed conditional write restores a `Creating` row and blocks writes until reconciliation or resume.

**Goal.** Choose and document the store assumptions, or prevent old writes from matching a new catalog.

**Details.**
- After CAS-368 step 1 of namespace create never resends a catalog row.
- Its first attempt can still be delivered late.
- A delayed conditional PUT of row x that expects etag E0 can land after another incarnation y was created, completed, removed and erased, when the catalog bytes equal E0 again.
- This needs a content-derived etag (the S3 dialect); the GCS-generation and emulated dialects mint etags and are not exposed.
- Result: a resurrected `Creating` row owned by a live fence.
- It blocks ref writes to that namespace (`checkPublicationAdmittedOrThrow`) until reconcile or the same-fence resume completes it.
- The exposure is bounded by the store's request lifetime and predates CAS-368.
- Two premises are unstated in `CA/Pool/CasRefCatalog.cpp`: the store applies a conditional PUT at most once, and only within a bounded time after the client gave up.
- Decide: state both premises in the code and docs, or add a revision field to the catalog body so equal bytes never give an equal etag (format change, frozen since 26.6.4).
- Update 2026-11-21: Partly stated already: `CasRefCatalog.cpp:305-307` records the 'store applies one conditional write at most once' premise.
- The 'only within a bounded time after the client gave up' premise and the docs side are still unstated.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A written decision: accept the request-lifetime bound and state both premises in `CasRefCatalog.cpp` and the CAS docs, or add a catalog revision field
- [ ] #2 If the revision field is chosen: a gtest delivers a first step-1 attempt after an erase of a later incarnation and sees the write refused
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
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: Pool/CasRefCatalog.cpp:298-310 states the at-most-once-conditional-write premise for createNamespaceStep1, not the bounded-time-after-client-gives-up premise; no catalog revision field; the decision is still unwritten. Changes: impact:availability; description: Update paragraph appended. Links: CAS-368 is still To Do in the backlog although the code comment at CasRefCatalog.cpp:302 already describes minting a fresh incarnation per decision (resend_unresolved = false); worth checking CAS-368 for closure. Would settle it: whether docs/en/antalya/cas states either premise (not searched).
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: unset -> L (label updated). Estimate: 3–5 h wording / 6–9 d format.
Assessment: size L, estimate 3–5 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: needs owner decision: Document the residual as an availability tradeoff unless supported stores must provide structural refusal of the delayed request.
Finding: One delayed first send can still match restored bytes. At-most-once application and client deadlines cannot rule it out.
Remaining work: For the documentation option, record owner acceptance and amend the step-1 comment and namespace creation docs to distinguish at-most-once application, first-delivery lateness, and the retry-later symptom. State a numerical application bound only with endpoint or proxy evidence. Client deadlines provide no store-side proof, and even a finite bound permits ABA if the churn fits inside it.
Links: CAS-368 and CAS-449 share the reminting fix, present on intent HEAD and the 26.8 base, absent on 26.6 by the recorded no-port decision.
Owner questions: 1. Accept and document potentially late application as an availability residual, require a qualified bound from each supported deployment, or require a versioned catalog revision? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-456
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
The deep study gave this task two sizes, S/L: S for the wording fix (3-5 h) and L for the format change (6-9 d). The size label was set to the larger one; the estimate label follows the first figure.
---

author: ga-review-20261122
created: 2026-11-22 10:34
---
GA review 2026-11-22: UNPROVEN for moving CAS from Experimental to GA (item Н2, gate G1: no silent wrong result or data loss).
What a user meets: A request already sent can be applied by the store after the lease is lost and a successor has taken over (catalog on `DROP`, `_files/`, the access probe, exact deletes).
Trigger and evidence: Mechanism found by reading the code; data loss was not reproduced and not excluded.
Workaround today: None recorded.
This task's part: States or closes the late first delivery premise of namespace create step 1. Other tasks of the item: CAS-343, CAS-486, CAS-385, CAS-370, CAS-454, CAS-371.
Needs: An experiment: a proxy delays a sent request beyond the lease, a successor takes over, the request is released, then `cas-fsck` must show no `dangling`. Owner decision: whether store-side protection is needed.
---
<!-- COMMENTS:END -->
