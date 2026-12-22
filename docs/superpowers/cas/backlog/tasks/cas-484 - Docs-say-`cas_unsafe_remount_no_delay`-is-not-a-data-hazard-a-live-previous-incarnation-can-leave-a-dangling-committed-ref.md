---
id: CAS-484
title: Correct the unsafe remount data-safety warning
status: Done
assignee: []
created_date: '2026-11-13 17:27'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:medium'
  - 'area:lease'
  - 'area:docs'
  - 'origin:review'
  - 'impact:ux'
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
  - 'risk:low'
  - 'estimate:1d'
  - '26.6:out-by-freeze'
dependencies: []
priority: medium
type: docs
ordinal: 589000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The documentation understates the danger of allowing two server processes to share a mount.

**Example.** The `cas_unsafe_remount_no_delay` description says the exposure is availability, not data.

**Goal.** Warn about potential data damage.

**Details.**
- docs/en/antalya/cas/configuration.md:114 says the unsafe remount knob is 'not a data hazard ... availability, not data'.
- The lease inventory (tmp/prbundle/wave2/lease-inventory.md, 2026-11-13, code read at a3967637843 of PR https://github.com/Altinity/ClickHouse/pull/2831) finds four writes that a still-alive previous incarnation of the same server uuid can start after a successor claimed without the wait: R1 birth + precommit + promote into a namespace with no catalog row while GC's orphan sweep, seeing a higher epoch, deletes the manifest body: a dangling committed ref (model counterexamples superseded_late_unbounded and cur_rowless_blobloss in CaGcRootLocalPartManifestCore_RESULTS.md); R2 commit of a part cloned by trusted-manifest evidence from a stale resident table after the source was dropped and GC deleted the blobs (outside default timing); R3 namespace files written with HEAD + If-Match blind to content: a lost table-level update; R4 catalog Live to Removing by the old incarnation: table wedged in Removing. Correct the docs sentence; decide whether R1 and R2 (small, no format change, need a model rerun) should be closed in code.
- Not established: no test read, no TLC run, R2's MergeTree callers not traced.
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
2026-12-01: the protocol decision (R1 to R4, the knob) moved to CAS-604; this task now covers the data-damage warning. Status left unchanged; mark done after the commit.

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 27c6f620b3f2; not pushed yet. Spec and reviews: tmp/stab/batch-04/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `16ac4426966d` (source commit `0d45d9f16aaf` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:26
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 docs/en/antalya/cas/configuration.md:113 still says 'That is not a data hazard ... The exposure is availability, not data'; the same wording is in the setting description ContentAddressedSettings.cpp:82. Changes: impact:ux; type unset -> docs: first deliverable is correcting the documented claim; R1/R2 code decision follows. Pointers stale: configuration.md:114 (now :113).
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: unset -> S (label updated). Estimate: 3–5 h wording + CI.
Assessment: size S, estimate 3–5 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Correct the setting text on both release lines and the intent branch, and track the remaining protocol questions separately.
Finding: Both lines overpromise. Intent HEAD guards stale hardlink sources, but raw files and catalog removal still rely on exclusive ownership.
Remaining work: Update the configuration row, setting description and availability-only source comment. Say that the setting requires an externally enforced single live process per root and UUID, and that overlapping holders can overwrite metadata or damage the pool. Explain the difference between preventing different bodies at one ref-log key and protecting writes to other keys.
Links: CAS-36 owns orphan sweep ordering. CAS-379 and CAS-391 overlap exact build/life/epoch binding. CAS-377 tracks source-confirmation release coverage and CAS-370 owns raw namespace-file writes. CAS-482 is the shelved death-witness design.
Owner questions: 1. Once the warning ships, retain the knob for environments that enforce exclusive ownership, or restrict it further? 2. Should stabilization include a separate live-twin repro and the R2 release port, or track those after the wording fix?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-484
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: A setting's description overstates its safety.
Exposure: Readers of the setting docs.
Fix: 3-5 h.
Effect on this task: The 26.6 wording port is dropped; the task continues for 26.8 and the intent branch.
---
<!-- COMMENTS:END -->
