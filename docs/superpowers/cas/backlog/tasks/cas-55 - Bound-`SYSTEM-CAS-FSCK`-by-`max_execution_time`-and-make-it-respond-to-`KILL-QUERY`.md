---
id: CAS-55
title: Make SQL fsck respect cancellation and deadlines
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-27 00:29'
labels:
  - 'user-impact:medium'
  - 'area:fsck'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1w'
milestone: m-7
dependencies:
  - CAS-9
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.cpp
  - src/Interpreters/InterpreterSystemQuery.cpp
priority: medium
type: enhancement
ordinal: 65000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A SQL fsck scan can hold lifecycle operations while it runs without a scan deadline.

**Example.** `SYSTEM CAS FSCK` can keep running after `KILL QUERY`.

**Goal.** Propagate query cancellation and deadlines through the entire scan.

**Details.**
- `runFsckNow` still holds `lifecycle_mutex` and calls `runFsck` without a scan deadline (`ContentAddressedMetadataStorage.cpp:1208-1221`). The old claim that partial reports are clean is false: `Tools/CasFsck.h:336-339` rejects them.
- Historical context (corrected above where needed): `runFsckNow` calls `Cas::runFsck(*store(), detail)` with no progress, deadline, partial flag or namespace prefix, and holds `lifecycle_mutex`
for the whole scan (`CA/ContentAddressedMetadataStorage.cpp:1170-1183`). The CLI passes all four (`programs/disks/CommandFsck.cpp:67`;
signature `CA/Tools/CasFsck.h:269-271`). The scan polls no query cancellation, so the statement
(`src/Interpreters/InterpreterSystemQuery.cpp:2610-2630`) ignores `KILL QUERY` and `max_execution_time`,
and FORGET, GC STOP and GC START block behind it. Serializing them against FSCK is deliberate; being unable to bound the scan is not.
FSCK does not finish on a ~30 GiB pool (`gc.md#fsck-scale-timeout`), so this is reachable in practice.
The earlier `FsckReport::clean` ignored `partial` (u07 `fsck-report-coverage-honesty`, case 0). It now rejects partial scans. Keep that guarantee when SQL returns partial results.

Provenance: BACKLOG/operability-and-introspection.md#lifecycle-verbs-wait-out-uncancellable-scans, SQL FSCK half (2031-triage CAS-049); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `SYSTEM CAS FSCK` with `max_execution_time` set returns a partial result, visibly marked partial, when the deadline passes
- [ ] #2 `KILL QUERY` stops a running `SYSTEM CAS FSCK` within one list page or ref walk step
- [ ] #3 A partial SQL result is never reported as clean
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
First recorded: 2026-08-21 (b2a38f0b611, by 'lifecycle-verbs-wait-out-uncancellable-scans')

2026-11-27: PR https://github.com/Altinity/ClickHouse/pull/2970 leaves this task open. The `SYSTEM CAS FSCK` scan has no scan head (`Backend/CasOwner.h`): a killed query only stops the retry of a failed request. The walk of that namespace then fails; the failure is recorded as a finding and the scan continues, unless it is the query's stored cause or `TIMEOUT_EXCEEDED`, which the catch in the walk rethrows. AC1-AC3 are unchanged. Also open, from the stop design: `runFsck` treats any escaping `TIMEOUT_EXCEEDED` as its own `--timeout` (`Tools/CasFsck.cpp`); the PR's `Retry::Bound::Source::OutsideCap` names a refusal by the tool's cap, but `GaveUp` still folds it into `Source::Policy`, so the give-up does not carry it.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 ContentAddressedMetadataStorage.cpp:1217 runFsckNow still calls Cas::runFsck(*store(), detail) with no deadline or cancellation. Changes: none. Pointers stale: ContentAddressedMetadataStorage.cpp:1170-1183 is now :1205-1218.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S -> M (label updated). Estimate: 2–3.5 days.
Assessment: size S -> M, estimate 2–3.5 days (bucket 1w), complexity medium, risk low -> medium, certainty high.
Recommendation: schedule: Make timeout and kill semantics explicit and deliver the incomplete-verdict change from CAS-9 with the SQL wiring.
Finding: SQL drops a deadline-killed query after the interpreter. Several FSCK replay and stream paths bypass the tool deadline.
Remaining work: Pass a query-scoped deadline and cancellation check from the interpreter through storage into the read-only scan. Take remaining time from query start and check again after the lifecycle lock. Extend coverage to all catalog/checkpoint reads, late revalidation, stream refill, retry waits and bounded CPU batches.
Links: CAS-9's partial-verdict change must land first or together. CAS-54 shares the lifecycle wait and CAS-502 shares long run scans. CAS-181 and CAS-341 share request cancellation and failure propagation.
Owner questions: 1. Should `timeout_overflow_mode=break` return a partial row and THROW retain the normal exception (recommended), or must the default THROW mode deliver a partial row as AC1 literally requests?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-55
---
<!-- COMMENTS:END -->
