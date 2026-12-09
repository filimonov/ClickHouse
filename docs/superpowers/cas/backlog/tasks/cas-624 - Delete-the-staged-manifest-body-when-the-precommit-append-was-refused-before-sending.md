---
id: CAS-624
title: >-
  Delete the staged manifest body when the precommit append was refused before
  sending
status: To Do
assignee: []
created_date: '2026-12-09 12:14'
updated_date: '2026-12-09 12:15'
labels:
  - 'area:write-path'
  - 'area:ref-ledger'
  - 'area:observability'
  - 'origin:soak'
  - 'complexity:small'
  - 'risk:medium'
  - 'confidence:solid'
  - 'user-impact:low'
dependencies:
  - CAS-446
references:
  - >-
    docs/superpowers/reports/2026-12-09-cas-s11-orphan-manifest-after-refused-precommit.md
priority: medium
type: bug
ordinal: 725000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An `INSERT` whose `precommitAdd` ref-log append is refused before any request is sent leaves its staged manifest body in the pool, and the abandon events say it was removed.

**Example.** S11 soak run `w2s11-T-r2` (2026-12-09, local RustFS): a 37 s store stall lapsed the mount lease; the append of one `INSERT` on `ch1` was refused with "was refused BEFORE any request was sent"; the `INSERT` failed with code 210; the 2871-byte body `.../0000000000000001-0000000000000b20/000001.zst` stayed through 9 forced GC rounds and the drain.

**Cause.**
- `PartWriteTxn::precommitAdd` sets `precommit_state = Uncertain` before the append and reverts it only on `RefAdmissionRefusedException` (`Pool/CasPartWriteTxn.cpp`).
- `CasRefLedger::commitRefChunk`, arm `!gave_up->sent_any`, completes the items with a plain `CasWriteRetryLater` (`Pool/CasRefLedger.cpp`), so the state stays `Uncertain`.
- `cleanupStagedManifestDebrisBestEffort` skips the body under `Uncertain` on purpose.
- `precommit_removed` and the `build_abort` reason ("appended a precommit-removal event for the live precommit (body left for GC)") are emitted also when the tolerant closure appended no op.

**Goal.** A refusal with nothing sent restores `NotAttempted`, so the writer deletes the body it provably owns alone. The two events state what was done.

**Direction.** Raise the type `precommitAdd` already treats as refused before queueing, or a distinct not-sent type. Log the `GaveUp` reason (lease fence or operation deadline).

**Not in scope.** Bodies left by a truly ambiguous append (request sent, answer unknown): see the task on current-epoch orphans.

**Provenance.** Found while investigating the one failed S11 run of the PR 3000 rework benchmarks; the path is identical in the base. Full trace with file:line: `tmp/pr3000-rework/results/s11-orphan-manifest.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A unit test refuses the precommit append with nothing sent and finds the staged manifest body deleted by the writer and the state `NotAttempted`
- [ ] #2 `sent_any` is shown exact for every item of a multi-item chunk, by a test or by a stated argument in the code
- [ ] #3 `precommit_removed` and the `build_abort` reason do not claim a removal or a GC hand-off when no op was appended
- [ ] #4 The refusal log line names the give-up reason
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
