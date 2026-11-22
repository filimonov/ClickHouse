---
id: CAS-28
title: Audit whether any reader resolves a blob without holding a ref
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:00'
labels:
  - 'area:read-path'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:speculative'
  - 'needs:repro'
  - 'origin:review'
  - 'impact:data-loss'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1d'
dependencies: []
references:
  - >-
    docs/superpowers/specs/2026-07-14-cas-readonly-replica-snapshot-pin-design.md
priority: low
type: spike
ordinal: 34000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Cross-node GC has no fence for a reader that holds no ref (R1/X1 ephemeral reader pin). For normal MergeTree this is covered: namespaces are per-server, `DataPart` lifetime holds the ref, and a live ref resolving to an absent object surfaces `FILE_DOESNT_EXIST` (INV-NO-DANGLE).
Before designing a pin, enumerate the read paths and show whether a ref-less reader exists at all (backup, `clickhouse-disks`, cross-node relink fetch are the candidates).

Provenance: BACKLOG/performance.md#read-write [R1/X1]. Verified 2026-09-26 against aefe80eba98 and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A written enumeration of every CA read entry point states which ref pins it
- [ ] #2 Either no ref-less reader exists (item closed with the enumeration) or a concrete path and a design task are filed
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

Identifier trace: the earliest docs mention of `DataPart` is 2026-06-02 (c0a7046a3a7); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: grep of docs/superpowers specs, reports and cas for 'ref-less reader' / 'ephemeral reader pin' finds only this task; the cited snapshot-pin spec exists (specs/2026-07-14-cas-readonly-replica-snapshot-pin-design.md) but no written enumeration of read entry points was found. Changes: impact:data-loss. Would settle it: The spec itself was not read, so an enumeration inside it under other wording is not excluded..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity medium, risk low, certainty high.
Recommendation: schedule: Record the caller-level lifetime contract and decide whether live-pool CLI reads warrant retention.
Finding: CLI reads hold only a blob window. SQL backup holds part pointers, and relink precommits before confirm.
Remaining work: Publish the inventory with the read-path documentation and file a follow-up for generic reads on a changing pool if they require stable bytes. Prefer documenting quiescence/best-effort access unless the owner commits to snapshot semantics.
Links: Overlaps CAS-25 on the read-plan seam, CAS-56 on diagnostic tooling, CAS-478 on cached observer state, and CAS-508 on staged-copy provenance. No hard prerequisite or stabilization PR for a pin.
Owner questions: 1. Should generic CLI part reads against a changing pool remain quiescent/best-effort access, or should they guarantee payload stability through the last byte?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-28
---
<!-- COMMENTS:END -->
