---
id: CAS-267
title: Resolve the unused envelope size argument
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:none'
  - 'area:formats'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - 'stab-20261201:skipped'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasBlobEnvelopeFormat.cpp
priority: low
type: chore
ordinal: 332000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An envelope inspection does not use the object size supplied by its caller.

**Example.** `decodeEnvelopeHeader` ignores `object_size`.

**Goal.** Remove the unused argument or validate it, and decide whether detailed fsck should sample an envelope.

**Details.**
- `Formats/CasBlobEnvelopeFormat.cpp:235` still ignores the argument. The staging length is computed rather than an independently measured object length.
- Historical context (corrected above where needed): `decodeEnvelopeHeader(std::string_view, uint64_t /*object_size*/, ObjectKind)` (`CA/Formats/CasBlobEnvelopeFormat.cpp:235`)
ignores the size its two callers pass (`CA/ContentAddressedTransaction.cpp:317`, S3-staging retag; `CA/Tools/CasInspect.cpp:548`).
The read path locates the payload by the pool's `blob_header_len`, not by the object's envelope, by design. A wrong offset
hands MergeTree shifted bytes, which its compressed-block checksums reject, so this is not an integrity gap.
Decide also whether fsck `detail` mode samples one envelope to prove `header_len == blob_header_len`.

Provenance: BACKLOG/formats-and-storage.md#blob-envelope-never-read-back (2031-triage CAS-089); verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The parameter is either checked (for example `header_len <= object_size`) with a gtest, or removed from the signature
- [x] #2 The fsck sampling question has a recorded yes or no; a yes adds the check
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
First recorded: 2026-08-21 (b03f1c765f8, by 'blob-envelope-never-read-back')

2026-12-01, stabilization: not taken as a small fix. 29 test callers, a size check would be vacuous, and fsck sampling needs the owner's answer. Evidence: tmp/stab/batch-01/DOSSIER-E.md.

Owner decision 2026-12-23: no envelope sampling in `cas-fsck`; `cas-inspect` is the diagnostic. This settles criterion 2. Left: remove the parameter.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (74811794e084). The unused parameter is removed. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Formats/CasBlobEnvelopeFormat.cpp:235 object_size still commented out and unused. Changes: none.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 2–3 h + CI.
Assessment: size XS -> S, estimate 2–3 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Remove the unused parameter and record the decision on optional fsck sampling.
Finding: Staging already checks the decoded offset. Its unused object length is computed, not measured.
Remaining work: Drop the parameter from the declaration, definition, two production callers and test callers. Keep staging's equality guard and the reader's fixed offset. Retain the golden format battery and malformed padding cases (`src/Disks/tests/gtest_cas_blob_envelope_format.cpp:266,329`) and run the existing envelope, staging retag, part-write, detached-upload and publication transport suites.
Links: No required predecessors or dependent tasks named. The API cleanup is suitable for one stabilization commit.
Owner questions: 1. Should detailed fsck add a one-body envelope-length diagnostic (yes, or no and keep inspection as the diagnostic)?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-267
---
<!-- COMMENTS:END -->
