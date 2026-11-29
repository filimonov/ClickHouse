---
id: CAS-196
title: "Guard the single precommit binding"
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:low'
  - 'area:write-path'
  - 'complexity:small'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1d'
dependencies: []
references:
  - R/Pool/CasPartWriteTxn.cpp
  - R/Pool/CasPartWriteTxn.h
priority: low
type: bug
ordinal: 253000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A repeated precommit can overwrite the only cleanup record.

**Example.** A second `precommitAdd` can replace the saved binding and leave the first one untracked.

**Goal.** Reject a second attempt and avoid claiming ownership on an idempotent re-add.

**Details.**
- No production path is known to call `precommitAdd` twice today. Current assignments remain at `Pool/CasPartWriteTxn.cpp:819-826`; successful calls set `Durable` at `:894`. Reject repeats before changing the saved binding, including after ambiguity or a no-op. Preserve the exact committed-match decision and make `abandon` a no-op for an unowned binding.
- Historical record, as originally reported; current corrections are above:

`PartWriteTxn` holds one precommit binding (`precommit_target_ns`, `precommit_final_ref`, `precommit_manifest`, `R/Pool/CasPartWriteTxn.h:378-380`), and every consumer assumes one.
`precommitAdd` (`R/Pool/CasPartWriteTxn.cpp:702`) overwrites it on every call (`:742-745`); a second call would orphan the first binding. No production path calls it twice today.
Also decide: the idempotent re-add arm still ends `Durable` (`:801`), so a later `abandon` appends a removal for a binding this build never owned and fails loudly.
Fix: throw `LOGICAL_ERROR` when `precommit_state != NotAttempted`, or hold a container all three consumers iterate.

Provenance: BACKLOG/ref-protocol.md#precommit-add-single-slot-guard (2031-triage CAS-072). Verified 2026-09-26 against b1c34d03479 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Refuse a second `precommitAdd`. Use a death test under `DEBUG_OR_SANITIZER_BUILD` for `LOGICAL_ERROR`.
- [ ] #2 Use a gtest to verify `abandon` is a no-op after an unowned idempotent re-add.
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
First recorded: 2026-08-21 (2a29781641d, by 'precommit-add-single-slot-guard')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasPartWriteTxn.cpp:742-787 precommitAdd checks only requireAlive and namespace match, then overwrites precommit_target_ns/final_ref/manifest/state with no NotAttempted guard. Changes: none. Pointers stale: R/Pool/CasPartWriteTxn.cpp:702,:742-745,:801 now :742,:783-787,:843; CasPartWriteTxn.h:378-380 not rechecked.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h + CI.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low -> medium, certainty high.
Recommendation: stabilization PR: Make each build's precommit slot single-use and distinguish an exact committed re-add from an ownership grant.
Finding: A second grant overwrites the only cleanup slot. A committed re-add creates no owner but still marks it Durable.
Remaining work: Reject a second precommit attempt with `LOGICAL_ERROR` before touching the saved binding, including after an ambiguous refusal or a successful no-op. Retain the single slot. Carry the exact committed-match decision out of the existing in-lane callback, following the synchronized output pattern in `promote` (:876–902). Publish it to the build only after successful append return.
Links: No prerequisite. CAS-379 and CAS-391 share the precommit append seam and deal with life/epoch admission. CAS-15 uses a separate scratch precommit and abandon pattern.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-196
---
<!-- COMMENTS:END -->
