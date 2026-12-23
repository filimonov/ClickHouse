---
id: CAS-112
title: Reject encrypted CAS disks when configuration loads
status: Done
assignee: []
created_date: '2026-09-26'
updated_date: '2026-12-23 00:10'
labels:
  - 'user-impact:medium'
  - 'area:mounts'
  - 'complexity:small'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'risk:medium'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
  - 'ga-20261122:major'
milestone: m-8
dependencies: []
references:
  - src/Disks/DiskEncrypted.cpp
  - src/Disks/DiskEncryptedTransaction.cpp
priority: low
type: bug
ordinal: 150000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An encrypted disk over CAS is accepted but cannot write part files.

**Example.** A table can be created, then its first insert gets `NOT_IMPLEMENTED`.

**Goal.** Reject the unsupported combination at configuration load, or support it.

**Details.**
- Until encryption over CAS is designed (`cas-encryption-at-rest`), the combination is accepted and then misbehaves: `DiskEncrypted` previously did not forward `isContentAddressed` (the earlier evidence named `ReadOnlyDiskWrapper.h:96` and base `IDisk.h:477`). It now forwards it (`DiskEncrypted.h:333`).
- The earlier analysis said CA-aware branches took the plain-object-storage path and reached CAS per-file autocommit rejections. Each rewrite gets a random IV (`src/Disks/DiskEncryptedTransaction.cpp:106-111`), so dedup disappears. `DiskEncrypted.cpp` validates only keys and paths. Loud failure, not corruption; fail-close at config load is cheaper than a runtime surprise.
- Provenance: BACKLOG/operability-and-introspection.md#encrypted-wrapper-hides-content-addressed (the config-validation alternative; 2031-triage CAS-060); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Declaring an `encrypted` disk over a `metadata_type=cas` disk fails at config load with an error naming both disks
- [ ] #2 The check is removed or relaxed by `cas-encryption-at-rest` when that lands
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
Merged from mounts-and-lifecycle.md #encrypted-over-cas-missing-gate: The earlier review found a loud `NOT_IMPLEMENTED` at the first `INSERT`, not silent corruption. It also said `DiskEncrypted.h:332` forwarded only `isPlain`; `DiskEncrypted.h:333` now forwards `isContentAddressed`. The IV-reuse concern remains separate.

First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `isContentAddressed` is 2026-06-04 (0f24cea5ab2); the finding itself has no record before this migration, so the creation date stays 2026-09-26.

2026-11-05: the loud-failure half landed differently: https://github.com/Altinity/ClickHouse/pull/2773 (antalya-26.8, 95544a2caaf) refuses at the first blob part-file write with NOT_IMPLEMENTED, so an encrypted-over-CAS table can be created and fails on INSERT. The config-load refusal in AC#1 would move the failure to startup; weigh it against CAS-129.1 (support), which would remove both refusals.

2026-12-22: linked to the umbrella task CAS-654 (CAS disk transaction interface, hard to break across release lines).

2026-12-23, checked at 65159a3eefb0. An `encrypted` disk over a CAS disk is refused when the disk is created or its config is reloaded (`src/Disks/DiskEncrypted.cpp`). CAS-129.1 removes the check when it adds support.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: 95544a2caaf is in the branch (refuses at first blob part-file write, NOT_IMPLEMENTED); src/Disks/DiskEncrypted.cpp has no content-addressed/CAS reference, so no config-load refusal exists (AC1 open). Changes: none. Links: Alternative: CAS-129.1 (forward isContentAddressed) would remove both refusals; weigh before implementing.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 4–7 h.
Assessment: size S, estimate 4–7 h (bucket 1d), complexity low, risk low -> medium, certainty high.
Recommendation: schedule: Reject the unsupported wrapper during disk configuration and document the restart impact of configurations accepted by older builds.
Finding: Both releases reject content-file writes only. The shared config parser can reject the resolved delegate before wrapper startup.
Remaining work: After resolving the delegate in `parseDiskEncryptedSettings`, reject `wrapped_disk->isContentAddressed` with a configuration exception naming the wrapper and immediate delegate. This uses the capability across cache/read-only aliases on current 26.8 (`src/Disks/DiskObjectStorage/DiskObjectStorageCache.cpp:21–40`, `src/Disks/ReadOnlyDiskWrapper.h:98`).
Links: No prerequisite. CAS-129 depends on this task in the backlog, although its design can proceed independently. CAS-129.1 owns the positive encrypted CAS lifecycle and removing the guard.
Owner questions: 1. Which lines should gain config-time rejection: 26.8/intent only, or also the maintained 26.6 line that currently fails at write time?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-112
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: Do not wrap a CAS disk in an `encrypted` disk.
Consequences: The unsupported setup fails at write time instead of config load.
Exposure: An unsupported disk configuration.
Fix: 4-7 h.
Effect on this task: 26.6 keeps the write-time failure; the task continues for 26.8.
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М6, gate G7: documented limits and refused unsupported setups).
What a user meets: Unsupported combinations are accepted and fail later: `encrypted` over CAS (issue #2213), `always_use_copy_instead_of_hardlinks` (the mutation repeats forever), persistent `Join`/`Set` tables (insert fails, rows vanish after restart), and the names `detached`/`moving`.
Trigger and evidence: Issue #2213 for the `encrypted` case; the others come from the task study.
Workaround today: None recorded.
This task's part: Refuses an encrypted disk whose delegate is a CAS disk at config load (issue #2213); 1 d. Other tasks of the item: CAS-111, CAS-318, CAS-194, CAS-261.
Needs: Just the work.
---

author: stabilization-20261122
created: 2026-11-22 12:49
---
Verified at 633c8b3bb1d (tmp/intents/stab/c112-encrypted-over-cas/VERDICT.md): REAL, but the refusal needs SHARED code. An `encrypted` disk over a CAS disk passes configuration load and the start-up access probe (the probe writes a non-part path, which CAS stores as a plain object); CREATE TABLE, SELECT and restart work; the first INSERT, merge, fetch or mutation fails with NOT_IMPLEMENTED 'Writing content part files through an encrypted content-addressed disk is not supported' (DiskEncryptedTransaction.cpp:93-98), before anything durable is written: no data loss. The task's claim that a random IV defeats deduplication is stale (`isContentAddressed` is forwarded at DiskEncrypted.h:333). A refusal at load is about 5 lines in `parseDiskEncryptedSettings` (shared DiskEncrypted.cpp): a CAS disk gets no callback when a wrapper takes it as delegate, so no CAS-owned place can do it. Risk of refusing at load: the parser also runs on reload and start, so an existing dormant pairing would then block server start. Needs the owner's word on touching the shared file (upstream first) and on that risk.
---
<!-- COMMENTS:END -->
