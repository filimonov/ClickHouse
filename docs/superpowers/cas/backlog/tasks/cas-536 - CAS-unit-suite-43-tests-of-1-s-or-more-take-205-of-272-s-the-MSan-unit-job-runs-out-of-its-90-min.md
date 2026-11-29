---
id: CAS-536
title: Reduce long waits in the CAS unit suite
status: To Do
assignee: []
created_date: '2026-11-24 15:39'
updated_date: '2026-11-24 20:18'
labels:
  - 'user-impact:none'
dependencies: []
ordinal: 641000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Reduce unnecessary real-time waits in the CAS unit suite.

**Why.** Slow tests delay feedback and can exhaust the CI job's time limit.

**Goal.** Keep the tests meaningful while meeting the owner's requirement that unit tests be fast.

**Details.** The figures below are historical. The current `CASGCReadAhead.AHintedUnreadyTakeIsAwaited` uses a notifying releaser in `gtest_cas_gc_read_ahead.cpp:743`; remeasure the full suite before attributing current time to these tests.

Release build, PR 2941 head 41f7c4935be (2026-11-24): 5188 tests, 272 s; 43 tests >= 1 s take 205 s; the other 5145 take 67 s. Slowest: CASRefWriterStalePrecommitSweep.SweepsOnlyStaleEpochPrecommitsKeepsCurrentEpoch 40.0 s; CASGCStopStart.OperatorStopPersistsAcrossTransientRecovery 21.0 s, StartAfterStopResumesBackgroundRoundsWithSameGcId 18.0 s, three scheduler self-exit tests 10.0 s each; CASGCReadAhead.AHintedUnreadyTakeIsAwaited 10.0 s (a deadlock until its 10 s guard expires: the gated read is released only after the take returns: also a correctness smell); CASOrphanManifestSweepSchedule.RejectsUnperformedOrInvalidProgress 8.7 s (from PR 2800); CASEnvelopeWiring.ProductionDispatchSelectsTheFrozenSingleAttemptClientPerVerb 7.5 s; a dozen 2.0 s deadline / drain tests. Round numbers point at real-time waits.
CI: 'Unit tests (msan)' on PR 2941 hit its 90 min limit at test 20,872 of 26,302 (head 41f7c4935be; not a hang: 148 thread stacks, no GC frame; tmp/intents/ci-20261124/MSAN-HANG.md). The same job took 72.7 min on 528db6e88f4. In CI CAS tests were 51 % slower than on that head, non-CAS 22 %; locally the suite did not slow down between the two pushes of 2026-11-24 (264 s -> 263 s on the common tests), so the read-ahead changes do not explain it. On the previous head the job died earlier on a non-CAS test (FileCacheTest.ReserveUndoneWhenKeyDirectoryCannotBeCreated; upstream fix ClickHouse#123176 is in master only, handed to the owners of the base).
Owner's rule: unit tests must be fast. Study in progress: tmp/intents/slow-tests/STUDY.md (per test: the wait, whether it is needed, the smallest fix, grouping by cause).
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
author: Claude
created: 2026-11-24 19:38
---
2026-11-24: PR 2941 merged into antalya-26.8 as 5d403850d26 (head 41f7c4935be). Not in it: c138c66a926 (candidate HEAD read-ahead fix, CAS-535 part c) and b0fb702cc1a (unit suite 272 s -> about 100 s, CAS-536); both sit on local branch work/antalya-26.8/cas-gc-followup-1, gated in release and ASan, reviewed, waiting for a new PR.
---

author: Claude
created: 2026-11-24 20:18
---
Correction: after the merge of PR 2941 the commit that cuts the suite from 272 s to about 100 s is f1eead38b8d on local branch work/antalya-26.8/cas-gc-followup-1 (with d052eea7ef0 for CAS-535). The hash b0fb702cc1a in the note above was the commit before the branch was rebuilt on the merge.
---
<!-- COMMENTS:END -->
