---
id: CAS-383
title: Verify that GC cannot delete a newly referenced blob
status: To Do
assignee: []
created_date: '2026-10-12 11:52'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:medium'
  - 'area:gc'
  - 'confidence:speculative'
  - 'needs:repro'
  - 'origin:noclock-audit'
  - 'impact:data-loss'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:duplicate'
  - 'deep-20261122:merge'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'risk:low'
  - 'estimate:1w'
milestone: m-8
dependencies: []
references:
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasGc.cpp
  - docs/superpowers/models/CaGcRoundDeferCore.tla
  - docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w2-gclease.md
priority: medium
type: research
ordinal: 477000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** A model assumes that a reference cannot appear between a check and deletion.

**Why.** A writer could commit an addition after GC samples the ledger but before its delete arrives.

**Goal.** Prove the real protection or expose the unsafe schedule and correct the model.

**Details.**
- The possible data loss is inferred and has not been demonstrated.
- Original evidence and design context follow.

`CaGcRoundDeferCore` forbids the schedule "sample no unfolded addition → writer commits an addition → DELETE lands" through an atomic guard the code does not have, so its green result does not validate the real protocol. Find the code protection (round floor, in-degree re-read, exact token) or the interleaving. docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w2-gclease.md (finding 1). Found by the codex model-atomicity audit (wave 2) on 2026-10-12; code steps verified by codex, harm as marked.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 verdict with the protecting happens-before or the interleaving; model guard replaced by the real one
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
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: docs/superpowers/specs/2026-11-19-cas-gc-body-delete-zero-proof.md (bf0fe3f20f9) states a round can include a later event of one namespace and miss an earlier one, and 'three schedules remove a body that a committed part still names', reproduced by unit tests on the real fold; status: proposal, not implemented. Changes: impact:data-loss. Links: related: spec 2026-11-19-cas-gc-body-delete-zero-proof.md (addition veto is the proposed fix); CaGcRoundDeferCore.tla guard still to be replaced by the real one. Would settle it: whether the task's exact interleaving (sample no unfolded addition, writer commits, DELETE lands) is one of those three schedules; the task's research verdict is still unwritten.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> duplicate (high), CHANGED: the intent implementation and late-delete fixture answer the runtime question, and the remaining model criterion is the CAS-505 model-of-record work.
Size: S -> M (label updated). Estimate: 3–5 d within CAS-505.
Assessment: size S -> M, estimate 3–5 d (bucket 1w), complexity high, risk high -> low, certainty high.
Recommendation: merge into CAS-505: Carry over the exact late-landing schedule and replace the historical atomic guard as part of the independent-frontier model. (merge target: CAS-505; no status or dependency changed, the merge is for the owner)
Finding: The delete can land after a missed commit. The old token misses; the model still needs independent cuts and landings.
Remaining work: AC1's runtime verdict is established on intent HEAD: a delete can be sent and land after a missed commit, but the fixture's stale token produces `Mismatch`. `CASGcRoundPoint.LateBodyDeleteLeavesTheIncarnationAWriterUploaded` parks the actual remove, runs `writeOnePart` through promote, then releases the delete and checks physical presence and fsck.
Links: CAS-504 supplies the shipped touched-zero rule. CAS-505 owns the replacement model. CAS-377 supplies the source overlap condition. CAS-376 and CAS-506 concern authority/baseline provenance.
Owner questions: 1. Should the older deferral model be visibly marked historical beside the new model, or retired from the current correctness index once the combined model lands?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-383
---
<!-- COMMENTS:END -->
