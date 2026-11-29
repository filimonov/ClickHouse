---
id: CAS-56
title: "Give operators a way to diagnose and repair damaged CAS objects"
status: To Do
assignee: []
created_date: '2026-08-04'
updated_date: '2026-11-22 00:58'
labels:
  - 'user-impact:medium'
  - 'area:fsck'
  - 'area:tooling'
  - 'area:docs'
  - 'confidence:solid'
  - 'origin:soak'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:epic'
  - 'difficulty:high'
  - 'risk:high'
  - 'estimate:more'
milestone: m-7
dependencies:
  - CAS-32
references:
  - programs/disks/CommandFsck.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.cpp
documentation:
  - docs/superpowers/cas/umbrella-roadmap.md
  - docs/en/antalya/cas/operations/troubleshooting.md
priority: medium
type: feature
ordinal: 66000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A damaged control object can leave a CAS namespace unable to recover or reclaim space.

**Example.** In the Stage-B soak, a damaged `_ckpt` left the ref lane in `CASRefNeedsRecovery` for about 20 minutes.

**Goal.** Give operators documented steps to diagnose damage and restore service.

**Details.**
- Live checkpoints need a verified same-life backup or another durable authority; deletion alone is not a recovery method. The claim below that no protocol change is needed for repair is not established.
- Historical task detail and provenance follow:

Stage-B soak injection (T8 criterion 4): one namespace `_ckpt` overwritten with garbage under a live writer. GC detected it and held the
namespace, as designed, but nothing repaired the object. The ref lane went to `CASRefNeedsRecovery` and stayed there for the remaining
~20 minutes, even after the original bytes were restored. Byte damage is outside the fault model, so this is not a correctness defect:
the pool fails closed forever and hands the operator no lever. A damaged `_pool_meta` is worse: every CLI tool opens through it, so it
also disables the instruments. Roadmap §7 lists "`cas-fsck` — diagnose and repair a damaged rebuildable object; runbook".
No protocol change is needed for diagnosis, repair of derived objects, or the runbook.

Provenance: BACKLOG/operability-and-introspection.md#damaged-object-repair ([damaged-object-diagnose-and-repair], evidence .superpowers/sdd/2026-08-02-cas-stage-b-remaining/crit4-injection-evidence/) and #pool-meta-bootstrap-blocks-dr-tools (2031-triage CAS-061); verified 2026-09-26 against 59494ebf366 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6). Overlaps gc.md#ckpt-damage-no-repair-path residual (b).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 All subtasks are done
- [ ] #2 A soak or integration scenario that damages a `_ckpt` ends with the lane `Ready` and GC reclaiming again, driven only by documented operator steps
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
The repair of a damaged `_ckpt` (the "repair" part of this task) is CAS-32, which absorbed the fsck-repair-derived-objects item; it is linked as a dependency, not a subtask.

First recorded: 2026-08-04 (84fc63e9511, by 'damaged-object-diagnose-and-repair')

2031-triage CAS-061: label added.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: parent task; blocked by CAS-32 (valid, no _ckpt repair in fsck) and child CAS-56.1 (valid), CAS-56.4 (valid). Changes: none. Would settle it: children CAS-56.1..56.4 are open; AC #2 scenario not found.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: missing live checkpoints are not recoverable by deletion, and the cited restore regression is off the delivery refs.
Size: L -> XL (label updated). Estimate: 11–17 working days.
Assessment: size L -> XL, estimate 11–17 working days (bucket more), complexity high, risk medium -> high, certainty high.
Recommendation: rewrite the task: Split exact-key read-only diagnosis from authority-backed offline recovery and replace the runbook's checkpoint deletion premise.
Finding: Live checkpoints need trusted restore. Raw diagnosis is absent, and the exact restore regression is off delivery refs.
Remaining work: Deliver the explicit raw read-only entry in CAS-56.2 first. Bypass eager pool startup only for that mode and give it a restricted backend read interface and configured prefix. Return exact bytes and observed identity without a catalog join or decode in raw mode; enforce the prefix and refuse writable mounts and raw repair.
Links: CAS-56.2 precedes the raw portion of CAS-56.1. CAS-56.4 and the umbrella scenario depend on CAS-32, CAS-56.1 and requalification of CAS-56.3. CAS-9 shares coverage reporting, and CAS-31 shares the suppression signal.
Owner questions: 1. Should CAS-32 ship an offline restore from a verified same-life backup first (recommended), or require reconstruction from a new source of durable authority before shipping recovery?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-56
---
<!-- COMMENTS:END -->
