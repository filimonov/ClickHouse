---
id: CAS-258
title: Check manifest size before building its text
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:low'
  - 'area:formats'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:2-3d'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPartWriteTxn.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasByteBudget.h
priority: low
type: chore
ordinal: 323000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A very large part manifest can consume memory before its size is checked.

**Example.** A legal manifest can exceed the 256 MiB encoded cap after text is built.

**Goal.** Count the exact encoded size before full materialization, preserving accepted manifests.

**Details.**
- The older claim below that the cap is unreachable is false. A uniform worst-case reservation would reject valid short entries. `CasPartWriteTxn.cpp:690-699` computes the digest and encodes before the cap check.
- Historical context (corrected above where needed): `stageManifest` encodes the whole canonical text and only then compares it against `kMaxManifestEncodedBytes = 256 MiB`
(`CA/Pool/CasPartWriteTxn.cpp:636-638`). The ref catalog and fold seal reserve before encoding through `fitsObjectCap`
(`CA/Formats/CasByteBudget.h:52`; `CasRefCatalogFormat.cpp:298`, `CasFoldSealFormat.cpp:217`).
Earlier review called this unreachable because entry-count and inline caps are checked first. The deep study found legal entries can reach the cap.
Behavior-only, no wire-format change.

Provenance: BACKLOG/formats-and-storage.md#manifest-encoded-cap-checked-after-materialization (2031-triage CAS-113); verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `stageManifest` refuses an over-cap manifest from an an exact encoded-size count before the first full text materialization, preserving the existing accepted boundary
- [ ] #2 A gtest covers the pre-encode refusal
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
First recorded: 2026-08-21 (e4494ebdf39, by 'manifest-encoded-cap-checked-after-materialization')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Pool/CasPartWriteTxn.cpp:665 fitsObjectCap(encoded_text.size(), 0, ...) runs on the already-encoded text. Changes: size small -> trivial (XS): one reservation before encode plus a gtest. Size: XS. Pointers stale: CasPartWriteTxn.cpp:636-638 is now :665.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the cap is reachable with legal entries and a uniform worst-case row reservation would reject supported manifests.
Size: XS -> M (label updated). Estimate: 1.5–2.5 days + gates.
Assessment: size XS -> M, estimate 1.5–2.5 days (bucket 2-3d), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Require exact-size rejection before the first full materialization, with the current accepted boundary and wire encoding preserved.
Finding: The cap is reachable with legal entries, and hashing materializes text first. Exact preflight preserves equality and short paths.
Remaining work: Add an exact, saturating byte count in `Formats/CasPartManifestFormat` and call it in `stageManifest` after constructing the descriptor identity and before `computePayloadDigest`. Share canonical field emission and the escaper with a count-only writer so limits do not depend on hand-copied constants.
Links: No prerequisite. CAS-509 shares the encoded cap boundary oracle and supersedes most of CAS-313's coverage work. CAS-313 also cites CAS-104 for the separate large-SQL run. Schedule with the writer-boundary tests.
Owner questions: 1. Should the rewritten ticket cover ordinary staging only or also the pre-stage encode in standalone repoint? Prefer both if the goal is to bound every writer-side full materialization.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-258
---
<!-- COMMENTS:END -->
