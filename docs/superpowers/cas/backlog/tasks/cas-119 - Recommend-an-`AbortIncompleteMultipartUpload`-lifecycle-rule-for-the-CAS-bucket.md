---
id: CAS-119
title: Finish guidance for incomplete multipart uploads and fsck bytes
status: Done
assignee: []
created_date: '2026-08-21'
updated_date: '2026-12-22 12:04'
labels:
  - 'user-impact:low'
  - 'area:docs'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'complexity:small'
  - 'difficulty:low'
  - 'estimate:half-day'
  - '26.6:out-by-freeze'
milestone: m-7
dependencies: []
references:
  - docs/en/antalya/cas/bucket-requirements.md
  - src/IO/WriteBufferFromS3.cpp
priority: low
type: docs
ordinal: 157000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** Unfinished multipart uploads can incur charges that fsck does not show. The guidance has no concrete lifecycle example.

**Example.** A killed upload can leave billed parts until a bucket rule aborts them.

**Goal.** Help operators configure cleanup and understand the fsck byte total.

**Details.**

- CAS writes through `WriteBufferFromS3`, which aborts multipart uploads on cancel and in its destructor, so only a process
kill or a failed `AbortMultipartUpload` leaves parts behind, billed until a bucket lifecycle rule expires them. Same as any
ClickHouse S3 disk, but CAS docs promise pool byte accounting, and the old claim that fsck `physical_bytes` counts only listed blob bodies is stale: current intent-aware accounting also counts intents
(`CA/Tools/CasFsck.cpp:746`, `:760`, `:1075`). The rule is now recommended in `docs/en/antalya/cas/bucket-requirements.md:54-57` and `configuration.md:114`, but a concrete example remains absent. The example should scope the rule to the physical pool prefix and choose a duration longer than legitimate uploads; one day is an example, not a universal limit. Cost only.

- Provenance: BACKLOG/operability-and-introspection.md#mpu-and-probe-debris-unaccounted (multipart half; 2031-triage CAS-082); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792. Per-class byte accounting is CAS-11.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `bucket-requirements.md` or the operations docs recommend an `AbortIncompleteMultipartUpload` lifecycle rule with an example
- [ ] #2 The fsck docs say `physical_bytes` defines its current counted object classes and excludes in-flight multipart parts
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
First recorded: 2026-08-21 (b183da7ea36, by 'mpu-and-probe-debris-unaccounted')

2026-12-01: done in the stabilization branch work/antalya-26.8/cas-stabilization-small-clean, commit 94a7b81a89e0; not pushed yet. Spec and reviews: tmp/stab/batch-04/.

The change is in draft pull request https://github.com/Altinity/ClickHouse/pull/3167 as commit `ff9abdc88db4` (source commit `bab49b7c3ee3` on the local branch `work/antalya-26.8/cas-stabilization-small-2` never reached `antalya-26.8`). Set Done when that pull request merges.

2026-12-19: the history of pull request 3167 was rebuilt into 41 commits (head `0154d3bbd588`); the commit hash above no longer exists on the branch. The change itself is unchanged: find it in the pull request by its subject.

2026-12-22: pull request https://github.com/Altinity/ClickHouse/pull/3167 merged into `antalya-26.8` as `6501593e0a74` (2026-12-22 06:24 UTC). Done.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: cas-pr1 bucket-requirements.md:57 recommends AbortIncompleteMultipartUpload lifecycle rule; configuration.md:114 too. Changes: none. Would settle it: AC #2: debugging.md:237 lists physical_bytes but no sentence found saying it counts committed objects only, not in-flight multipart parts; an example rule in AC #1 not verified.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the rule recommendation shipped, but its example and the fsck byte definition are absent on all three refs.
Size: XS -> S (label updated). Estimate: 1–2 h.
Assessment: size XS -> S, estimate 1–2 h (bucket half-day), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Finish the existing recommendation with a pool-prefix-scoped S3 rule and document what the current release's fsck total measures.
Finding: All refs recommend the rule but lack a concrete example and fsck byte scope. Intent HEAD counts intents as well as bodies.
Remaining work: In `bucket-requirements.md`, add an S3 Lifecycle JSON example with an enabled rule, a `Filter.Prefix` using the actual physical pool key prefix, and `AbortIncompleteMultipartUpload.DaysAfterInitiation`. Keep it an abort-only rule. Relate the interval to the longest legitimate upload and retain one day as an example.
Links: Coordinate the rule example with CAS-243, which edits the same bucket page and explicitly allows this rule. CAS-11 owns future per-class accounting and can update the definition when that changes. CAS-369.1 is a separate mount-time alternative.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-119
---

author: freeze-26.6-20261122
created: 2026-11-22 10:08
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: severe consequences).
Workaround: No defect that users hit.
Consequences: Docs omit unfinished multipart costs from the fsck total.
Exposure: Readers of the CAS docs.
Fix: 1-2 h docs.
Effect on this task: The 26.6 docs backport is dropped; the task continues for 26.8.
---
<!-- COMMENTS:END -->
