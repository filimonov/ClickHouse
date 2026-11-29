---
id: CAS-552
title: Record completed GC cleanup pages when a later page fails
status: To Do
assignee: []
created_date: '2026-11-27 00:33'
labels:
  - 'user-impact:low'
  - 'area:gc'
  - 'area:observability'
  - 'origin:review'
  - 'confidence:plausible'
  - 'complexity:trivial'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md
priority: low
type: bug
ordinal: 657000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Garbage collection can omit completed cleanup work from its counters after it is stopped. Operators then see too few deletions and leaks.

**Example.** Page one deletes keys and records leaks; page two is killed. The completed page is missing from `system.cas_gc_log` and profile events.

**Goal.** Record completed pages even when a later page throws.

**Details.**
- `Gc/CasGc.cpp` accumulates the janitor counters and emits `CASGCNamespaceCleanupLeaks` and phase metrics after its loop. A stopped-owner rethrow skips this accounting.
- PR 2970 introduced this behavior; previously accounting ran after the catch.
- Emit completed page counters on scope exit, as ref cleanup already does.
- Report: `tmp/intents/gaps/AB-FINAL-REVIEW-r6-astra.md` (backlog, exceptional janitor exit).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A janitor run whose second page throws after the first page published still records the first page's deletes and leaks (gtest)
<!-- AC:END -->
