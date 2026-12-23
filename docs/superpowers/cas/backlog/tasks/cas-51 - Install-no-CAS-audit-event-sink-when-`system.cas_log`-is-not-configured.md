---
id: CAS-51
title: Skip the audit sink when CAS logging is disabled
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-23 00:10'
labels:
  - 'user-impact:low'
  - 'area:observability'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - 'impact:cost'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
  - 'stab-20261201:skipped'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/ContentAddressedMetadataStorage.cpp
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.h
documentation:
  - docs/superpowers/cas/umbrella-roadmap.md
priority: low
type: enhancement
ordinal: 61000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Disabling the CAS audit log still leaves event creation and dispatch work.

**Example.** Without a configured `cas_log`, the sink discards events only after dispatch.

**Goal.** Avoid installing a sink when the log is disabled.

**Details.**

Historical evidence and implementation context:

Removing the `<cas_log>` section is the documented way to disable the log, and `createSystemLog` then returns null
(`src/Interpreters/SystemLog.cpp:136-139`). But `makeCasEventSink` (`CA/ContentAddressedMetadataStorage.cpp:570-574`) returns a sink
whenever a context exists and checks for the log only inside the sink (`:587-589`). So `Pool::hasEventSink` (`CA/Pool/CasPool.h:865`)
says true, every emission site builds a full `CasEvent` and takes the dispatcher mutex, and the row is dropped at the end.
This contradicts the code's own claims (`CasPool.h:850-851`, `:863-864`, `CA/Pool/CasEventDispatcher.h:44`).
Wasted work only; nothing is lost. Fix: ask `getContentAddressedLog()` when building the sink and return an empty function when absent.
A one-shot check at pool open is enough: disabling the log is a static config choice. Event volume itself is a separate item (roadmap §3 "`cas_log` volume").

Provenance: BACKLOG/operability-and-introspection.md#cas-event-sink-installed-when-log-disabled (2031-triage CAS-104); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 With the `cas_log` section absent, `hasEventSink` is false for a CAS disk and no `CasEvent` is constructed on the write path
- [x] #2 With the section present, events reach `system.cas_log` as before
- [x] #3 The comments in `CasPool.h` and `CasEventDispatcher.h` about the disabled path are true again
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
First recorded: 2026-08-21 (2583e3427aa, by 'cas-event-sink-installed-when-log-disabled')

2026-12-01, stabilization batch 1: dropped at the spec review. Deciding the sink from the config at disk open can mute a working audit log: a config reload replaces the live config while the system logs are constructed once, so a disk opened after a reload that removed <cas_log> would skip the sink although the log still accepts events (Server.cpp:2815, Context.cpp:7133-7143, SystemLog.cpp:355-361). It also throws in processes without an application config (gtests through DiskFactory). Needs one startup decision shared with system-log initialization: a design, not a small fix. Evidence: tmp/stab/batch-01/SPEC-REVIEW-r1-sol.md.

2026-12-17: PR 3121 (https://github.com/Altinity/ClickHouse/pull/3121, "Keep CAS log rows emitted before the system logs exist") merged into `antalya-26.8` as merge commit `3f56661956c2`. `system.cas_log` and `system.cas_gc_log` now have a process-wide queue each (`CasSystemLogQueue`); a CAS disk mount creates it early only when the server config has the log's section, and the delivery gate of the disk reads `ContentAddressedLog::hasLogQueue` (`ContentAddressedMetadataStorage.cpp:594`). That is the gate on config presence this task asks for, and it keeps the rows of an early-opening disk. Not checked against this task: that no `CasEvent` is constructed on the write path with the section absent (criterion 1), and the comments named in criterion 3.

2026-12-23, checked at 65159a3eefb0. All criteria are met. Without a `cas_log` section no log queue is made, and the emit sites check that. Tests: `CASEvent.DisabledLogDeliversNothingOnPartWriteGcOrMountAndEnablingLaterDelivers`, `test_cas_log_early_rows`.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 ContentAddressedMetadataStorage.cpp:576-596: makeCasEventSink returns {} only for a null context; getContentAddressedLog() is checked inside the sink lambda (`if (!log) return;`), so hasEventSink stays true with the log disabled. Changes: impact:cost; label quick-win. Pointers stale: ContentAddressedMetadataStorage.cpp:570-574 and :587-589 are now ~:576-580 and ~:594-596.
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 5–8 h.
Assessment: size XS -> S, estimate 5–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Gate sink installation on the startup configuration and prove that an early-opening disk still delivers enabled audit events.
Finding: Gate on config presence. An early CAS disk can open before system logs exist, so a pointer check would mute enabled audit.
Remaining work: At sink construction, use the server startup `cas_log` section-presence predicate used by `SystemLogs`. Keep weak-context delivery and its late log lookup for configured logs. Install once before pool traffic and preserve the pre-traffic setter contract.
Links: No hard dependency. CAS-290 reduces enabled log volume. CAS-8 fixes attribution on delivered rows. Suitable for one stabilization commit with its regression.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-51
---
<!-- COMMENTS:END -->
