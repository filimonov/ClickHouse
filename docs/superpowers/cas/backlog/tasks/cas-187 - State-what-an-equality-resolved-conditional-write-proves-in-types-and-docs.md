---
id: CAS-187
title: "Make resolved CAS writes distinguish proof from authorship"
status: To Do
assignee: []
created_date: '2026-08-20'
updated_date: '2026-11-22 10:08'
labels:
  - 'user-impact:none'
  - 'area:backend'
  - 'area:docs'
  - 'complexity:medium'
  - 'confidence:solid'
  - 'origin:issue'
  - 'impact:ux'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/issues/2207'
  - R/Backend/CasRequests.cpp
  - R/Gc/CasGcMetaWriter.cpp
documentation:
  - docs/en/antalya/cas/architecture/backend.md
priority: low
type: chore
ordinal: 244000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A successful read can show that a value exists without proving which writer created it.

**Example.** An equality-resolved write returns the observed token with `resolved_by_read`.

**Goal.** Make that distinction explicit in types and documentation.

**Details.**
- Issue #2207 (2031-triage CAS-021) read an equality-resolved write as authorship.
- The integrity consequence is neutralized (delete-site in-degree re-read, exact-token deletion, fence check before publication), so this is honesty, not safety.
- Done since: `slotOccupy` and its `NotUnresolved` label are gone; `Committed` carries `resolved_by_read` (`R/Backend/CasWriteResult.h:42`, set at `R/Backend/CasRequests.cpp:1069`).
- Still open: the resolved arm returns the observed occupant's etag as if this call authored it; no trust-model doc block at the resolution ladder; no ownership-decidability table by key class (immutable content-addressed, mutable identity-in-payload, mutable identity-free, owner anchor `claimOwnerOrThrow`).
- Also owed: cross-reference sentences at `writeCondemnedMeta` and `reconcileMetaClean`, pin tests renamed to read as spec, and one trust-model paragraph in `docs/en/antalya/cas/architecture/backend.md`.
- Stale condemn-marker memo: accepted residual (user decision 2026-08-20).
- Rejected: a re-read fix, which costs one billable GET per graduating condemned entry to save free DELETEs in a rare race.
- Sanctioned: label the self-heal as "spared by token rotation", zero extra requests; first re-check whether the `(ref, token)`-keyed memo (`R/Gc/CasGcMetaWriter.cpp:204-213`) still admits the race.
- Provenance: BACKLOG/ref-protocol.md#cas-021-followups items (1), (2), (3). Verified 2026-09-26 against b1c34d03479 and 0dbbd797792 (resolved_by_read present, slotOccupy absent on both).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 No caller can read an equality-resolved outcome's etag as its own write without naming `resolved_by_read` (type-level split or accessor)
- [ ] #2 The resolution ladder carries the trust-model block and the decidability table; `backend.md` has the paragraph
- [ ] #3 The stale-memo self-heal is counted or logged as benign, or a note records that the memo keying closed the race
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
First recorded: 2026-08-20 (99031303637, by 'cas-021-followups')

2026-10-13: the member-lifecycle spec (docs/superpowers/specs/2026-10-13-cas-member-lifecycle-design.md, D4) adds `owner_nonce` to every owner write, so an equality-resolved owner write becomes decidable (no two writes share bytes). The ownership-decidability table this task asks for gets the owner-anchor row as "decidable since owner_nonce". Owner decision 2026-10-13: not done in the lifecycle PRs; stays here.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1: resolved_by_read still exists as a flag (CasRequests.h:463, CasServerRoot.h:58); backend.md has no equality-resolved trust-model paragraph; no owner decision reverses the task. Changes: impact:ux. Pointers stale: R/Backend/CasWriteResult.h:42 and CasRequests.cpp:1069 not re-checked; resolved_by_read now also appears in Pool/CasServerRoot.*. Would settle it: whether the type-level split (AC1) or the ladder doc block exists in CasRequests.cpp.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: authorship typing and documentation remain open, but the marker work is legacy-only and the claimed owner nonce never shipped in this representation.
Size: M (unchanged). Estimate: 2–3 d.
Assessment: size M, estimate 2–3 d (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Specify outcome provenance and key-class guarantees for generation 4, and keep any legacy marker observability as an explicit release-line decision.
Finding: Public success token hides provenance. Owner life is not a per-attempt nonce, and marker work is legacy-only.
Remaining work: Make the successful outcome carry explicit provenance, with distinct access to an acknowledged token and to the incarnation known to contain the intended bytes. Preserve the common success representation if it keeps the existing visitors simple, but remove unrestricted field access and name the provenance-erasing helper for its actual observation contract or make it return success only.
Links: CAS-173 inventories the affected calls. CAS-81 covers the catalog lane using these results. CAS-497 covers historical marker cleanup evidence.
Owner questions: 1. Should the type/docs change ship on generation 4 only, or be backported to a marker-protocol release? 2. Should `CASGCIntentCreated` count confirmed establishment, or should acknowledged and equality-settled successes have distinct accounting?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-187
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Outcome provenance of equality-resolved writes is not typed (code clarity).
Exposure: Maintainers.
Fix: 2-3 days.
Effect on this task: No backport to a marker-protocol release; the task continues for generation 4.
---
<!-- COMMENTS:END -->
