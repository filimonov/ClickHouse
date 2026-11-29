---
id: CAS-116
title: Measure migration to CAS and back at production scale
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 00:57'
labels:
  - 'user-impact:medium'
  - 'area:soak'
  - 'area:docs'
  - 'complexity:large'
  - 'risk:medium'
  - 'confidence:solid'
  - 'needs:measurement'
  - 'origin:review'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:do-now'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:2w'
milestone: m-0
dependencies: []
references:
  - docs/en/antalya/cas/operations/migration.md
documentation:
  - docs/superpowers/cas/umbrella-roadmap.md
priority: high
type: task
ordinal: 154000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** Measure a multi-TB migration to CAS and back.

**Why.** Operators lack measured migration time, object-store request costs and GC load at production scale.

**Goal.** Publish the measured throughput and limits after checking data and fsck in both directions.

**Details.**
- Roadmap §1 blocks the first deployment on "migration tested at scale in both directions"; §7 lists "Migration at scale" open. `docs/en/antalya/cas/operations/migration.md` documents `ALTER TABLE ... MOVE PARTITION` onto CAS and rollback, but no run at realistic size exists. `MOVE PARTITION` to a CAS disk re-packs every part, so its request count, duration and GC load on the pool are unknown at scale.
- The mixed-version rollout half of the source item moved to `format-version-rollout-design`.
- Provenance: BACKLOG/operability-and-introspection.md#b13-migration-path ([B13]); verified 2026-09-26 against dd0ed2f263a.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A recorded run moves at least one multi-TB table onto CAS and back, with duration, S3 request counts and GC round times
- [ ] #2 Row counts and checksums match before and after each direction, and fsck is clean
- [ ] #3 `migration.md` states the measured throughput and any limits found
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
First recorded: 2026-09-26 (4afa7f68ee1, by 'b13-migration-path')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (medium). Evidence: docs/en/antalya/cas/operations/migration.md has no throughput or measured numbers (grep empty); AC1 run not recorded in the task. Changes: none. Would settle it: a recorded multi-TB move run.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: L (unchanged). Estimate: 5–7 days.
Assessment: size L, estimate 5–7 days (bucket 2w), complexity medium, risk medium, certainty high.
Recommendation: do now: Qualify the actual first-deployment disk pair with a measured multi-TB round trip and publish the results in the migration guide.
Finding: Small moves pass in archived evidence. Multi-TB two-way throughput, exact request costs and GC drain are unmeasured.
Remaining work: Reuse S36 placement and checksum oracles in a separate scale profile on the intended S3-compatible provider with enough rollback capacity for the full selected dataset. Record build/ref, provider and region, replicas, cache and staging settings, volume/policy, part count and size distribution, and actual source compressed bytes.
Links: No hard code dependency.
Owner questions: 1. Which disk pair, S3 provider and pinned deployable build should qualify the gate: local ↔ cached CAS, ordinary S3 ↔ cached CAS, or both? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-116
---
<!-- COMMENTS:END -->
