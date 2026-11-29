---
id: CAS-129
title: Design encrypted CAS disks and their deduplication scope
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 01:00'
labels:
  - 'user-impact:medium'
  - 'area:formats'
  - 'area:write-path'
  - 'complexity:large'
  - 'risk:high'
  - 'touches:on-s3-format'
  - 'confidence:solid'
  - 'needs:spec'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:2w'
milestone: m-6
dependencies:
  - CAS-112
references:
  - src/Disks/DiskEncryptedTransaction.cpp
  - src/Disks/DiskEncrypted.h
documentation:
  - docs/superpowers/cas/umbrella-roadmap.md
priority: low
type: design
ordinal: 167000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An encrypted CAS disk cannot write ordinary content part files today.

**Example.** A part-file write raises `NOT_IMPLEMENTED`.

**Goal.** Specify encryption, deduplication, key rotation, and compatibility.

**Details.**
- `DiskEncrypted.h:333` now forwards `isContentAddressed`; the older claim below that the wrapper hides it is false. `DiskEncryptedTransaction.cpp:93-100,125` rejects content writes and creates a random IV for rewrites.
- Historical context (corrected above where needed): Roadmap §1 milestone "Encrypted disks". No implementation on either branch. Two facts decide the design: `DiskEncrypted`
mints a random IV per rewrite (`src/Disks/DiskEncryptedTransaction.cpp:106-111`) while CAS hashes the bytes it receives,
so dedup vanishes entirely; and the wrapper previously hid `isContentAddressed`. The design must choose dedup scope and key/hash
derivation (per-encryption-key scope was the original direction) and fit decision-4 (new format version if the envelope changes).

Provenance: BACKLOG/operability-and-introspection.md#b17-encryption-at-rest ([B17]); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A spec decides dedup scope and how blob keys are derived under encryption
- [ ] #2 The spec states the format-version impact under decision-4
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
First recorded: 2026-09-26 (4afa7f68ee1, by 'b17-encryption-at-rest')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: design question stands (no spec found); cas-pr1 DiskEncrypted.h:333 now forwards isContentAddressed, so the second half of the premise (wrapper hides it) is stale. Changes: none. Links: CAS-129.1 covered the forwarding. Pointers stale: DiskEncrypted.h:333 forwards isContentAddressed; task text says wrapper hides it. Would settle it: whether the random-IV rewrite at DiskEncryptedTransaction.cpp:106-111 is unchanged.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: L (unchanged). Estimate: 4–6 days design.
Assessment: size L, estimate 4–6 days (bucket 2w), complexity high, risk high, certainty high.
Recommendation: needs owner decision: Choose whether the first release must deduplicate independent writes within an encryption domain, then specify the matching key, rotation and compatibility contract.
Finding: Random-IV ciphertext changes the CAS address. Forwarding shipped; dedup, relink and rotation still need a design.
Remaining work: Write a threat model and freeze the release scope before choosing the derivation. Prefer an explicitly isolated CAS pool per encryption domain with the existing random-IV payload and ciphertext digest for a first compatibility release if reuse of already-encrypted objects is sufficient. That preserves the CAS layout and codecs.
Links: CAS-112 is the declared interim guard dependency. Design can proceed independently. CAS-129.1 implements the supported transaction and relink path after this decision. No stabilization commit for the feature.
Owner questions: 1. Is first-release dedup required across independently encrypted writes, or is reuse of already-encrypted blobs within a domain sufficient? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-129
---
<!-- COMMENTS:END -->
