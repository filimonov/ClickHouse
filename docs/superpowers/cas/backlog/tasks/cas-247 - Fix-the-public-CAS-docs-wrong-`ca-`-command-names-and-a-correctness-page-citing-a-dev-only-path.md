---
id: CAS-247
title: Remove development paths from the CAS correctness page
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:low'
  - 'area:docs'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
milestone: m-7
dependencies: []
references:
  - docs/en/antalya/cas/architecture/correctness.md
  - docs/en/antalya/cas/roadmap.md
priority: medium
type: docs
ordinal: 312000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The public correctness page points readers to a development-tree harness.

**Example.** `architecture/correctness.md:47,57` cites `utils/ca-soak/`, which is not part of the shipped docs.

**Goal.** Describe the safety evidence without relying on paths outside the shipped docs.

**Details.**
- Review item 12c found 15 unregistered `ca-*` command names on 7 pages. They have since been corrected. The old locations were `roadmap.md:51` (x4), `architecture/garbage-collection.md:247,257,258`, `architecture/correctness.md:51` (x2), `architecture/read-path.md:81` (x2), `architecture/manifests-and-refs.md:125,276`, `architecture/blob-protocol.md:189`, and `architecture/replication.md:123`.
- Registered names include `cas-fsck`, `cas-inspect`, `cas-gc-dryrun`, `cas-gc-rebuild`, and `cas-drop-member`.
- Item 12a found `architecture/correctness.md:21,25` citing `docs/superpowers/models/`. Those citations are gone on this branch; the harness paths remain. Cite shipped material or ship a public subset.
- CAS-109 also edits `roadmap.md`; CAS-60 documents the `cas-*` commands in `clickhouse-disks.md`.
- Provenance: `BACKLOG/docs-and-cleanup.md#public-docs-accuracy-m12` (umbrella review M12), 12a and 12c. Item 12b was dropped as done (a923b9888b6). The count was re-derived as 15, not 10. Verified 2026-09-26 against 6eb16e1cc56.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 No page under `docs/en/antalya/cas/` names a `ca-` prefixed `clickhouse-disks` command
- [ ] #2 `correctness.md` cites no path outside the shipped docs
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
First recorded: 2026-08-21 (3c7cd13190e, by 'public-docs-accuracy-m12')

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit db63c1e6c9ad; not pushed yet. Spec and reviews: tmp/stab/batch-04/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `97a6e3717f0d` (source commit `b3d90986fafb` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:20
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: cas-pr1 docs/en/antalya/cas: grep for unregistered ca-<cmd> names finds none (only utils/ca-soak and ca-pool example prefix); correctness.md has no docs/superpowers citation. Changes: none. Pointers stale: the 15 ca-* occurrences and correctness.md:21,25 citations are gone. Would settle it: correctness.md:47,57 still cite utils/ca-soak/ (in-repo dev path); whether AC #2 allows that is a judgement call.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: done -> valid (high), CHANGED: AC #2 explicitly excludes the two surviving development-tree paths, and 26.6 also retains the original model path.
Size: S (unchanged). Estimate: 1–1.75 h across lines.
Assessment: size S, estimate 1–1.75 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Remove the development-tree paths from the correctness page while retaining the descriptions of the safety evidence.
Finding: Command names are fixed. Two absent harness paths survive at HEAD, and 26.6 also cites the dev-only model directory.
Remaining work: Edit `architecture/correctness.md` to describe the harness by name, keep the S30 history and its regression name, and make the caveat about model drift intelligible on the page. Apply the same narrow edit on each maintained docs line and replace the two 26.6 model path references with a local table introduction and heading. Link to the shipped debugging page if adding operator follow-through.
Links: CAS-109 shares the roadmap page but addresses format policy. CAS-60 owns the command and exit-code reference. Neither blocks this fix.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-247
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Docs command examples and wording.
Exposure: Readers of the CAS docs.
Fix: Under 1 h per line.
Effect on this task: The 26.6 docs variant is dropped; the task continues for the current docs.
---
<!-- COMMENTS:END -->
