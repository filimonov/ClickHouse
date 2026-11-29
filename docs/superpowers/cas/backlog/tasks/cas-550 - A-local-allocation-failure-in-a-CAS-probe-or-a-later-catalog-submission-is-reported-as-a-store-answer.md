---
id: CAS-550
title: "Report local allocation failures as memory errors"
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
labels:
  - 'user-impact:low'
  - 'area:backend'
  - 'area:observability'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-sol.md
priority: low
type: bug
ordinal: 655000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** CAS can report a local memory failure as a store or corruption error. The wrong message sends operators to the wrong cause.

**Example.** A failed probe allocation can become `CORRUPTED_DATA` during fresh-root bootstrap.

**Goal.** Propagate local allocation failures without changing their error.

**Details.**
- `Backend/CasOwner.h` says a local fault is surfaced unchanged. Three places break that:
- A sentinel probe that fails to allocate its local read buffer gets `CANNOT_ALLOCATE_MEMORY`, a `Poco::Exception` outside the recognized deterministic codes; the probe adapter (`CasObjectStorageBackend`) returns `Indeterminate`. The caller retries to its bound, and fresh-root bootstrap (`CasServerRoot`) can report `CORRUPTED_DATA` for the allocation failure.
- A local `MEMORY_LIMIT_EXCEEDED` in a probe takes the same store-error path.
- After an unresolved catalog send, a local allocation failure in a later hot-key submission becomes the sticky `NETWORK_ERROR` (210) in `casUpdateImpl` (`CasRefCatalog`) instead of propagating.
- Consequence: a wrong error label and bounded extra requests; an operator is sent to the store or to corruption for a memory problem.
- The probe masking exists before PR 2970; the conversion in the catalog exit is new in it.
- Fix direction: recognize `CANNOT_ALLOCATE_MEMORY` and a local `MEMORY_LIMIT_EXCEEDED` as local faults at the probe adapter, the engine boundary and the catalog exit. Keep the deliberate memory-limit retry on ordinary reads (CAS-341).
- Reported in `tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md` (backlog, production probes) and `AB-FINAL-REVIEW-r6-sol.md` (backlog, memory pressure).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A probe whose local buffer allocation throws `CANNOT_ALLOCATE_MEMORY` or `MEMORY_LIMIT_EXCEEDED` propagates that exception instead of returning `Indeterminate` (gtest)
- [ ] #2 Fresh-root bootstrap does not report `CORRUPTED_DATA` for an allocation failure (gtest)
- [ ] #3 After an unresolved catalog send, a local allocation failure in a later submission propagates unchanged (gtest)
<!-- AC:END -->
