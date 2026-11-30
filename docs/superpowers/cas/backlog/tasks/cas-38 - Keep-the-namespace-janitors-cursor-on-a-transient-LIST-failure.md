---
id: CAS-38
title: Keep janitor progress after a transient listing failure
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-30 21:20'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-8
dependencies: []
references:
  - CA/Gc/CasNamespaceJanitor.cpp
  - src/Disks/tests/gtest_cas_namespace_janitor.cpp
  - 'https://github.com/Altinity/ClickHouse/pull/2483'
priority: low
type: bug
ordinal: 48000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A listing failure on the first page of a janitor pass can reset saved progress. Repeated failures can delay cleanup.

**Example.** A transient `LIST` error can send the next pass back to the start of the namespace prefix.

**Goal.** Keep progress on transient errors while handling deterministic cursor rejection.

**Details.**
- `NamespaceJanitor::runOnePage` historically reset the durable cursor to an empty `GcMaintenanceState` on any LIST exception (`CA/Gc/CasNamespaceJanitor.cpp:38-46`), not only on a deterministic rejection.
- A backend whose LIST fails at a comparable rate pins the janitor at the head of the prefix and dead-life debris never drains.
- Not loss.
- Fix: keep the cursor on a transient failure; reset only on a deterministic rejection or after N consecutive failures.
- Spec B4 changes the pacing knobs, not this.
- Provenance: BACKLOG/gc.md#janitor-cursor-rewind-on-list-error (2031-triage CAS-078); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and altinity/antalya-26.6.
- Update 2026-11-21: Remaining scope is the first page of a pass only: it resets the cursor on a LIST failure unless a query stop was requested (CasNamespaceJanitor.cpp:77-82).
- Later pages already keep the cursor.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A test with an injected transient LIST failure shows the next round resumes from the saved cursor
- [ ] #2 A deterministic rejection still resets the cursor, and the existing pinned test is updated to the new rule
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
First recorded: 2026-08-21 (e811b3d68f4, by 'CAS-078')

2026-10-05: partly covered by draft PR #2483. A `LIST` failure on a page after the first of a pass keeps the cursor the previous page published (`CASNamespaceJanitorBatches.ListFailureAfterTheFirstPageKeepsTheCursor`). The first page of a pass still resets the cursor on any `LIST` failure, transient or not, so AC #1 holds only for later pages and AC #2 is unchanged.

2026-12-01, stabilization: not taken as a small fix. 'Deterministic rejection' is not defined in the task, and the change would flip a pinned test. Evidence: tmp/stab/batch-01/DOSSIER-A.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Gc/CasNamespaceJanitor.cpp:77-82: on any LIST exception the first page of a pass still writes GcMaintenanceState{} (cursor reset), transient or not; later pages keep the cursor (test ListFailureAfterTheFirstPageKeepsTheCursor in gtest_cas_namespace_janitor_batches.cpp). Changes: description: Update paragraph appended. Pointers stale: CasNamespaceJanitor.cpp:38-46 moved to :77-82.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Preserve the cursor on LIST errors and restrict reset to a demonstrably invalid persisted cursor.
Finding: First-page LIST failures can rewind both lines. The cursor is an exclusive last key, and the rejection fixture uses a generic throw.
Remaining work: In `CasNamespaceJanitor.cpp` and its header, drop the catch-all reset and the first-page parameter from the GC caller. Prefer a local validity check for a nonempty cursor outside the namespace listing prefix. Keep the existing decode-corruption recovery and use an exact observed-token reset for positively invalid cursor content, with the established bounded attempt, surfaced settlement failures and no deletes or retry-from-head in the same pass.
Links: #2483 and CAS-29.9/CAS-29.9.1 own multi-page pacing and batching. Independent of those follow-ups and suitable for one stabilization commit if reset stays local.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-38
---
<!-- COMMENTS:END -->
