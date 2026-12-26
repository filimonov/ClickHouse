---
id: CAS-539
title: Prevent a failed finalize from leaving a deleted upload source
status: Done
assignee: []
created_date: '2026-11-25 03:42'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:medium'
dependencies: []
ordinal: 644000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A failed staging finalize can leave a pending upload pointing to a deleted local file.

**Example.** If a caller continues the transaction and writes the same content, commit may select that file.

**Goal.** Keep the entry and source consistent, or prevent the transaction from committing.

**Details.**
- Found by the review of the inline-placement spec (`tmp/intents/gaps/SPEC-INLINE-REVIEW2-astra.md`, finding 5), confirmed in code by the spec author.
- Independent of inline placement.

- `stageBlobPartFile` pushes the pending record before `buildFor` and `putEntry` finish (`ContentAddressedTransaction.cpp:915-917`).
- A failed finalize cancels the buffer and removes the local file (`:2153-2162`, `src/IO/WriteBuffer.cpp:98-102`).
- Lookups take the FIRST record of a ref (`:241-243`, `:1995`), so a later successful write of the same content can select the deleted file as its upload source.
- With S3 staging the durable finalize precedes the callback; a later failure leaves private staging debris for the sweeper.

- Reachability: needs a caller that keeps writing in the same transaction after a failed finalize.
- None is known; `MergeTree` was not searched for one.

- Line numbers are from `f1eead38b8d`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A search of `MergeTree` callers says whether any keeps writing after a failed finalize
- [ ] #2 A red test: fail the staging callback, write the same content again, commit; the upload source must exist
- [ ] #3 Entry and its source are installed atomically, or the transaction becomes uncommittable after a partial installation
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
2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (96a9378a5c36). All three criteria are met. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan. Set Done after the merge.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`.
<!-- SECTION:NOTES:END -->
