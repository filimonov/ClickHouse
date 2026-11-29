---
id: CAS-295
title: 'Require an explicit request to create a CAS pool'
status: To Do
assignee: []
created_date: '2026-09-26'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:mounts'
  - 'risk:medium'
  - 'touches:settings'
  - 'confidence:plausible'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'complexity:large'
  - 'difficulty:medium'
  - 'estimate:2w'
  - 'ga-20261122:major'
milestone: m-4
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.cpp
  - src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.h
documentation:
  - docs/en/antalya/cas/configuration.md
  - docs/en/antalya/cas/quick-start.md
priority: medium
type: design
ordinal: 372000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A writable CAS disk can create an empty pool when its prefix is mistyped. Data then appears to be missing.

**Example.** An empty `pool_prefix` location takes the bootstrap path and creates `_pool_meta`.

**Goal.** Require an explicit creation request and distinguish creation from read-write and read-only opens.

**Details.**
- The roadmap's `Store::open` is now `Cas::Pool::open` (`CA/Pool/CasPool.cpp:383`; now `:447`). It creates `_pool_meta` for `BootstrapResidual::EmptyOrProbeOnly`, opens an existing pool writable, or uses `PoolConfig::read_only` (`CA/Pool/CasPool.h:224`). `openForDecommission` (`CasPool.h:426`) is a fourth entry.
- DRAFT-51 wants a further `reader` mode. The owner must choose how creation is requested: a disk setting, a `SYSTEM CAS` verb, or first-mount only with an explicit flag.
- Provenance: `umbrella-roadmap.md` section 5 bullet `Store::open` modes; filed 2026-09-26 by user decision. Related: DRAFT-51. Verified 2026-09-26 against `c16a2589f56` (`cas-gc-rebuild`) and `8d62c314ec1` (`altinity/antalya-26.6`).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The owner picks how a pool is created, and the choice is recorded
- [ ] #2 A writable open of an empty prefix without the create request fails with a message naming the prefix
- [ ] #3 Create, read-write and read-only are separate entry points with their own tests, and existing pools open unchanged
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
First recorded: 2026-09-26 (filed during the Backlog.md migration; no earlier trace in docs/superpowers history)

Identifier trace: the earliest docs mention of `_pool_meta` is 2026-06-02 (cafc256906e); the finding itself has no record before this migration, so the creation date stays 2026-09-26.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: CasPool.h:436 single static Pool::open plus openForDecommission :442 and openForMigration :445; no separate create entry point found. Changes: none. Pointers stale: CasPool.cpp:383 / CasPool.h:224,426 moved (open now CasPool.h:436). Owner question: How is pool creation requested: a disk setting, a SYSTEM CAS verb, or first-mount only with an explicit flag?
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M -> L (label updated). Estimate: 5–7 d.
Assessment: size M -> L, estimate 5–7 d (bucket 2w), complexity medium, risk medium, certainty high.
Recommendation: needs owner decision: Choose the creation interface before splitting bootstrap from ordinary mounts, since the choice changes first-start and test provisioning.
Finding: Writable open can mint without explicit intent. Its second meta read may mint even after the first saw an existing pool.
Remaining work: Prefer a one-shot offline `clickhouse-disks cas-create-pool` with an explicit selected disk and prefix confirmation, so ordinary restarts retain no provisioning permission. Reuse the pre-open dispatch pattern from `programs/disks/DisksApp.cpp:629–644` and the exact storage/path mapping in `openPoolView`. Keep an explicit `create` path for fresh provisioning, `openReadWrite` for existing-pool writer admission, and `openReadOnly` for observation.
Links: No backlog dependency. DRAFT-51 can build on the mode distinction after its own GC pin design. Coordinate the interface with offline migration and provisioning workflows.
Owner questions: 1. Should creation require a one-shot `clickhouse-disks` command (recommended), a startup-only per-disk opt-in removed after first success, or a `SYSTEM CAS` command on an explicitly registered unmounted disk?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-295
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М11, gate G4: pool is operable and verifiable).
What a user meets: A typo in the prefix silently creates a new pool, so the tables seem to vanish.
Trigger and evidence: Reasoned from the code; no observation cited.
Workaround today: None recorded.
This task's part: Splits `Cas::Pool::open` into explicit create, open read-write and open read-only so a typo does not create a pool; large, 5-7 d.
Needs: Just the work: large, 5-7 d.
---
<!-- COMMENTS:END -->
