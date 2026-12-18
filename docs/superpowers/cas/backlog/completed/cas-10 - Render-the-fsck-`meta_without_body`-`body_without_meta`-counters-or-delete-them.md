---
id: CAS-10
title: Remove or report the old marker pairing counters
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 10:07'
labels:
  - 'user-impact:none'
  - 'area:fsck'
  - 'area:observability'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:2031-triage'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
milestone: m-7
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Tools/CasFsck.h
  - src/Interpreters/InterpreterSystemQuery.cpp
priority: low
type: chore
ordinal: 16000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The former fsck counters for missing blob and marker pairs no longer apply.

**Example.** The current report counts `legacy_marker` instead.

**Goal.** Keep the report aligned with the current marker protocol.

**Details.**
- The pairing counters and the obsolete comment were removed. `Tools/CasFsck.h:184-187` says pairing no longer exists; `Tools/CasFsck.cpp:1881,2094` counts and renders legacy markers.
- Historical context (corrected above where needed): Previously, `runFsck` counted `meta_without_body` and `body_without_meta` (`CA/Tools/CasFsck.cpp:1047,1050`), but no surface printed them:
not `formatFsckSummary` (`:1150`), not the SQL columns (`contentAddressedFsckColumns`/`appendContentAddressedFsckRow`,
`src/Interpreters/InterpreterSystemQuery.cpp:2455`, `:2506`), not `programs/disks/CommandFsck.cpp`, and `detail` emits no
per-object row. The field comment (`CA/Tools/CasFsck.h:114`) says "Counted and reported", which was false and has been removed.
Both were advisory and correctly excluded from `clean` (pinned by `src/Disks/tests/gtest_cas_fsck.cpp`). A counter nobody can
read is not an audit signal.

Provenance: BACKLOG/operability-and-introspection.md#fsck-meta-body-counters-unrendered (2031-triage CAS-062); verified 2026-09-26 against aefe80eba98 (cas-gc-rebuild) and 0dbbd797792 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Either both counters appear on the summary line, the SQL row and as `detail` rows naming the hash, or the counters and the comment are removed
- [ ] #2 A test fails if a counted field is not rendered on the chosen surfaces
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
2026-11-30 review: closed, the pairing counters and their obsolete comment were removed; `Tools/CasFsck.h:184-187` documents and counts legacy markers instead, and `Tools/CasFsck.cpp:1881,2094` renders them.

First recorded: 2026-08-21 (4268978c8f7, by 'fsck-meta-body-counters-unrendered')

2026-10-12 noclock audit (docs/superpowers/cas/2026-10-12-late-request-audit/objects/SUMMARY.md#orphan-meta): `meta_without_body` is reachable without a bug — a failed advisory marker delete after a body delete is swallowed (`GcMetaWriter::submit`) and the entry is dropped; nothing sweeps it. The fsck comment claiming the lifecycle never leaves an orphan marker is wrong; report it as a warning. Closed for good by the deferred-marker-delete task.

Closed for good by CAS-360.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: no meta_without_body anywhere under cas-pr1 src, docs or programs; counter removed in f18db8f4008 (blob intents / legacy markers); task notes say closed by CAS-360. Changes: none. Pointers stale: all cited line numbers and both counters are gone. Would settle it: AC #2 (test that fails if a counted field is not rendered): kFsckFields table at CasFsck.cpp:1843 exists but no gtest referencing it was found.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: generation 4 removed both counters, but both marker-protocol delivery refs still count them without rendering them.
Size: S (unchanged). Estimate: 5–8 h for legacy render.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: rewrite the task: Close the generation-4 scope and ask whether to retain diagnostics for the two marker-protocol release lines.
Finding: Generation 4 removed both counters. Both marker-protocol release refs still count them without rendering them.
Remaining work: Generation 4 needs no change for this task. If keeping the legacy signal, use the existing mismatch scans in `CasFsck.cpp` to build keyed advisory detail rows and publish both totals through `formatFsckSummary` and `InterpreterSystemQuery.cpp`. Extend the existing two mismatch gtests with exact summary values and keyed detail assertions. Update `05020_cas_fsck` SQL shape coverage, and exercise nonzero row values in the SQL fixture if available.
Links: CAS-360 fixed the marker-adoption race and marker-delete round bound on the old protocol. It did not remove or render these counters there. Generation-4 removal is in `f18db8f4008`. No task prerequisite or unblocker identified.
Owner questions: 1. On the marker-protocol release refs, should operators get both advisory counts and keyed CLI detail, or should the counters and their documented promise be retired?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-10
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Fsck marker counters are not shown with key detail.
Exposure: Operators of marker-era pools.
Fix: 5-8 h patch and second-line port.
Effect on this task: 26.6 does not change; the decision remains for the 26.8 marker line.
---
<!-- COMMENTS:END -->
