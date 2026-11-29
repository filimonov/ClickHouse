---
id: CAS-507
title: "Combine the blob-intent workload with the main soak harness"
status: To Do
assignee: []
created_date: '2026-11-19 22:48'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:none'
  - cas
  - soak
  - tests
  - 'area:soak'
  - 'confidence:solid'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
priority: medium
type: chore
ordinal: 612000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The blob-intent workload and its consistency checks live in a separate soak driver.

**Why.** A killed GC leader never wakes up, so a kill-only run cannot check a living deposed leader.

**Goal.** Share the main fault module and retain the workload and oracle in one harness.

**Details.**
- Two soak harnesses exist. The main one, `utils/ca-soak/soak/`, has the fault set (`chaos.py`: kill, restart, short `docker pause`, a long freeze of one replica past the mount-lease TTL plus the GC fence margin, store outage). A second one was written for the blob deletion intents work under `tmp/intents/soak/` (`soak.sh <seconds> <binary>`, `driver.py`): a workload of 40 fixed contents re-inserted and dropped, cross-table copies (`ATTACH PARTITION FROM`, `MOVE PARTITION`, clone), an oracle that counts intents against GC rows and treats seven fsck categories as hard, and originally only `kill -9` as a fault. Its 2 h runs said nothing about a deposed but alive GC leader, because a killed process does not wake up. Do: move the workload and the oracle of the lane driver into the main harness as a profile; keep one fault module; delete the scratch harness; make the README say which profile answers which question. Since 2026-11-19 the lane driver calls the main harness's fault module for pause / long freeze. `tmp/intents/soak/soak.sh:213-223` still starts those faults.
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
created: 2026-11-21 08:24
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: master tree utils/ca-soak/README.md lines 10-11 list the `intents` and `combined` profiles; utils/ca-soak/soak/intents.py holds the intent-churn workload and oracle inside the main harness. Changes: area set to soak; size unset -> trivial (XS): delete the scratch harness after confirming nothing needs it; risk set to low; confidence set to solid; impact:operability; type unset -> chore: cleanup of a duplicate harness. Size: XS. Would settle it: The scratch harness tmp/intents/soak (driver.py, faults.py, bin, cfg) still exists, so 'delete the scratch harness' is not done; one fault module is not checked (tmp/intents/soak/faults.py still exis….
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: The unified runtime and short proofs exist in an uncommitted working tree. Delivery, scratch runner retirement, and qualified GC-leader fault coverage remain.
Size: XS -> M (label updated). Estimate: 2–3 days + soak.
Assessment: size XS -> M, estimate 2–3 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Land a reproducible unified harness from a clean checkout, migrate the scratch entry point after coverage is established, and retain the archived evidence.
Finding: Unified profiles passed short proofs in an uncommitted tree. Scratch runner remains and the required GC cut is unproven.
Remaining work: Gather the harness changes and required imports/configs into a reviewable branch, excluding unrelated experiments and run artifacts. Port the scratch fast tuning as an explicit stand option and document equivalent commands. For a run claiming mid-intake coverage, require observed leadership, successful fault commands, takeover and resume, and record the intake phase and handoff witnesses.
Links: CAS-505 needs cross-table workload and deterministic GC interleavings. CAS-221 needs the unified long-run evidence. CAS-511 can affect the clean drain under kills and has separate product work.
Owner questions: 1. Which maintained branch should own the harness deliverable, the harness-bearing master lineage or an Antalya release branch that would receive a new harness tree? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-507
---
<!-- COMMENTS:END -->
