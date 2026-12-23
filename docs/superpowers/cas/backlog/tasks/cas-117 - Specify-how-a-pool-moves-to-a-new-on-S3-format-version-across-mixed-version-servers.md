---
id: CAS-117
title: Specify a safe format upgrade for a CAS pool
status: To Do
assignee: []
created_date: '2026-07-13'
updated_date: '2026-12-23 11:35'
labels:
  - 'user-impact:medium'
  - 'area:formats'
  - 'complexity:medium'
  - 'risk:high'
  - 'touches:on-s3-format'
  - 'touches:settings'
  - 'confidence:solid'
  - 'needs:spec'
  - 'origin:review'
  - 'impact:availability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:owner-decision'
  - 'deep-20261122:certainty-high'
  - 'difficulty:high'
  - 'estimate:1w'
  - 'ga-20261122:major'
milestone: m-9
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasFormat.h
documentation:
  - docs/superpowers/cas/umbrella-roadmap.md
priority: medium
type: design
ordinal: 155000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A future format upgrade may require stopping every server in a pool. No general rolling upgrade policy is specified.

**Example.** The generation 4 migration runs offline; step `M6` prevents older readers from reopening the pool.

**Goal.** Define a safe upgrade and downgrade order for future format changes. Decide whether rolling activation is required.

**Details.**
- Current migration is offline and one-way, with separate `M6` and `M8` boundaries (`docs/en/antalya/cas/operations/migration.md`). The roster and setting below are possible design choices, not established requirements.
- decision-4: every format change after `26.6.4.20001.altinityantalya` ships a new version with a compatibility path and a
documented upgrade order. Readers already fail closed on an unknown version (`UNKNOWN_FORMAT_VERSION`,
`CA/Formats/CasFormat.h:70`, `CasPartManifestFormat.h:100`), so a server that writes a newer format before every pool member
reads it breaks the others. Missing: a durable pool roster of member versions and a `max_content_addressable_pool_format`
(or equivalent) setting that holds writers at the old version until all readers are upgraded. Neither exists on either
branch; no rollout spec exists in `docs/superpowers/specs/`. Originally needed before the first post-freeze format change; generations 3 and 4 now have the offline migration described above.

Provenance: BACKLOG/operability-and-introspection.md#b180-format-freeze (rollout half, [B180]) and #b13-migration-path (mixed-version rule); verified 2026-09-26 against dd0ed2f263a and 0dbbd797792. Related decision-4.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A spec defines the rule (read new before write new), where the roster lives, and how writers learn the allowed version
- [ ] #2 The spec gives the documented upgrade and downgrade order for a two-version pool
- [ ] #3 Review and accept the spec before the next incompatible format change; the former target was format v2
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
First recorded: 2026-07-13 (45a6c8ee2b6, by 'B180 / format-freeze')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: no max_content_addressable_pool_format / member-version roster identifier in cas-pr1 src/Disks nor a rollout spec under docs/superpowers/specs. Changes: impact:availability.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: generation 4 already has an offline, one-way upgrade and mixed-version activation remains a future design.
Size: M (unchanged). Estimate: 3–5 days design.
Assessment: size M, estimate 3–5 days (bucket 1w), complexity high, risk high, certainty high.
Recommendation: needs owner decision: Record the generation-4 compatibility policy and decide whether a future release must support rolling activation.
Finding: Generation 4 already has an offline one-way path. The 26.8 base raises floor 3 on mount. Rolling activation is still open.
Remaining work: First reconcile decision-4 and the generation-4 runbook, including the separate M6 and M8 boundaries. If rolling support is required, specify it for the next generation. Define exact durable membership and capabilities covering writers, observers, GC and tools, with admission or explicit retirement, and a conditional activation record tied to incarnation fencing.
Links: CAS-109 should describe the approved policy. CAS-272 is adjacent for relink across differing capabilities and cannot make pool-wide activation safe. DRAFT-44 needs a version plan if the manifest digest semantics change.
Owner questions: 1. For future incompatible generations, is offline conversion acceptable, or must routine upgrades support rolling activation? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-117
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М3, gate G5: supported storage and upgrade matrix).
What a user meets: The move from 26.6 to 26.8 is offline-only and irreversible: after step M6 26.6 cannot open the pool. Downtime is about `(K + 2B) * L / C`; for 1 million bodies, about 63 min at minimum. There is no policy for future upgrades.
Trigger and evidence: Reasoned and documented; the residual races are described. No observation cited.
Workaround today: None recorded; the move is offline-only.
This task's part: Specifies how a pool moves to a new on-S3 format version across mixed-version servers; the GA assessment says it covers only future upgrades, not a rollback. Other tasks of the item: CAS-410, CAS-490.
Needs: Owner decision; a design of 3-5 d.
---
<!-- COMMENTS:END -->
