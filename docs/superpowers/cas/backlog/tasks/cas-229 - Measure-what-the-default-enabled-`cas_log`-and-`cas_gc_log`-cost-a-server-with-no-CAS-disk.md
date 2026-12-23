---
id: CAS-229
title: Measure idle CAS log overhead without a CAS disk
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-12-23 00:22'
labels:
  - 'user-impact:none'
  - 'area:observability'
  - 'risk:low'
  - 'confidence:plausible'
  - 'needs:measurement'
  - 'origin:review'
  - 'impact:cost'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:schedule'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-7
dependencies: []
references:
  - programs/server/config.xml
  - src/Interpreters/SystemLog.cpp
priority: low
type: research
ordinal: 287000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure idle memory, threads and periodic work, then address or record any cost.

**Why.** The default server configuration enables two CAS logs even without a CAS disk. An operator starts a server without a CAS disk and still has both log configurations.

**Details.**
- `<cas_log>` and `<cas_gc_log>` are enabled in the default `programs/server/config.xml` (`:1201`, `:1321`), so every server, CAS or not, carries them.
  The claim that they cost nothing without a CA disk (no table created, no flush work) was never measured.
  Separate from CAS-51, which is a CA disk with the log absent.
- Provenance: BACKLOG/testing-and-ci.md [cas-log-zero-overhead-verify]; verified 2026-09-26 against 8b87aa15d21.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 On a server with no CAS disk, a measurement shows whether the two logs create tables, threads or periodic flush work
- [ ] #2 Any non-zero cost is removed or recorded as its own task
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
First recorded: 2026-08-04 (f08734d17df, by 'cas-log-zero-overhead-verify')

Measured 2026-12-23 on `antalya-26.8` at `65159a3eefb0`, release build: two idle servers without a CAS disk, same config with and without `<cas_log>` and `<cas_gc_log>` (`flush_interval_milliseconds` 7500), two runs of 35 s each.
- Tables: none. `system.cas_log` and `system.cas_gc_log` do not exist until the first row.
- Threads: 2 more (`SystemLogFlush`, one per log): 175 against 173.
- Heap: about 9.5 MB more (`jemalloc.allocated` 136.4-136.5 MB against 126.9-127.0 MB). The likely source is the queue reserve, `reserved_size_rows` 8192 for each log (`SystemLogBase.cpp`, `queue.reserve`).
- Periodic work: each thread wakes once per flush interval, 4 context switches in 35 s. No difference in CPU: 97-99 ticks in both.

Criterion 2 is open: keep this cost, as for every other configured system log, or lower `reserved_size_rows` for the two logs in the default config.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: cas-pr1 programs/server/config.xml:1229-1241 and :1353-1362 still enable both logs by default; grep of master docs/superpowers/reports for a no-CAS-disk overhead measurement finds none. Changes: impact:cost. Pointers stale: config.xml:1201 and :1321 are now :1229 and :1353. Would settle it: Absence of a measurement was checked only in docs/superpowers/reports; no run was made (read-only pass)..
---

author: deep-grooming-20261122
created: 2026-11-22 01:00
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS -> S (label updated). Estimate: 3–5 h.
Assessment: size XS -> S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: schedule: Measure the two idle flush workers and queue reservations, then record the measured cost in a follow-up if it remains.
Finding: Both logs reserve queue space and start workers with no CAS disk. Empty periodic wakes skip INSERT and table creation.
Remaining work: Compare fresh data paths on the same binary and config with just the two sections removed in the control. Record startup allocation and private RSS separately because reserved slots need not be resident. Count `SystemLogFlush` TIDs and per-TID wakeups/CPU over several intervals, and inspect `system.tables` plus flush traces before any manual flush. In separate runs check explicit flush and eager prepare.
Links: CAS-51 covers an existing CAS disk with the audit log disabled. CAS-290 covers event volume with active CAS. No prerequisite or known unblock. A documentation correction can be small and self-contained. The measurement itself is research.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-229
---
<!-- COMMENTS:END -->
