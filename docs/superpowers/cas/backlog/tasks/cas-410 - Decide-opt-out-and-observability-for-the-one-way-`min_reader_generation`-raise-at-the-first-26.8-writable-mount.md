---
id: CAS-410
title: Show the pool reader generation and audit irreversible migration
status: To Do
assignee: []
created_date: '2026-10-22 07:59'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'area:mounts'
  - 'area:formats'
  - 'area:observability'
  - 'risk:medium'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:review'
  - 'impact:operability'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'estimate:2-3d'
  - 'ga-20261122:major'
milestone: m-7
dependencies:
  - CAS-346
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.cpp
  - docs/en/antalya/cas/configuration.md
priority: medium
type: design
ordinal: 513000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An operator cannot see the pool's reader generation in `system.cas_mounts`. An upgrade can permanently prevent older servers from opening the pool.

**Example.** After migration step M6 raises the floor to 3, a 26.6.x server cannot open the pool.

**Goal.** Make the current floor and irreversible migration visible. Record the release-specific upgrade decision.

**Details.**
- The current build creates pools at generation 4. Mounts do not raise the floor. The offline `clickhouse-disks cas-migrate-pool` performs the transitions. `Pool/CasPool.cpp:429-437` rejects lower floors; `Tools/CasMigratePool.cpp:166-202` reports the floor.
- Decide whether migration audit belongs in structured CLI output or needs a durable handoff to `system.cas_log`. Check the upgrade wording in `docs/en/antalya/cas/configuration.md` against `docs/en/antalya/cas/operations/migration.md`.
- Historical context, superseded for the current build: On `feature/cas-disk-transactions` @ 7a16106160c (19 commits on PR Altinity/ClickHouse#2579 head e612f2f6c94, antalya-26.8) a writable mount by a 26.8 server raises the pool's `min_reader_generation` from 1 to 2 once, before any owner `Move` exists (`Pool/CasPool.cpp` `Pool::open`); the setting `cas_ref_move_enabled` that gated it in the draft was removed. After the raise 26.6.x refuses to mount; a 26.6.x node that is already mounted keeps running but cannot re-mount after a lost lease or fence. Reviewers (UX, compat, quality) rated the lack of a switch and of a signal as major; the owner kept the one-way raise (upgrade order: stop every 26.6.x first, documented in `docs/en/antalya/cas/configuration.md`). Open decisions: (1) a lazy raise at the first `Move` append instead of at mount; (2) an operator-visible signal: `system.cas_mounts` column, a ProfileEvent/log line (today only the log line 'min_reader_generation raised 1 -> 2'); (3) whether a read-only 26.8 mount should ever raise (it does not today).
- Provenance: umbrella review of the owner-Move series, 2026-10-22 (majors 2, perspectives UX/compat/quality); `tmp/clean/umbrella_review.md` in worktree antalya-26.8-pr-2159.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Record the shipped release-specific floor and migration decisions.
- [ ] #2 Make the floor visible without reading logs, with a test.
- [ ] #3 Align the upgrade guidance in `docs/en/antalya/cas/configuration.md` with the migration procedure.
- [ ] #4 Add `min_reader_generation` to `system.cas_mounts` using `PoolMeta`.
- [ ] #5 Decide and test a durable audit of the irreversible raise, including whether `cas_log` is required.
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
2026-10-22, second umbrella review of `feature/cas-disk-transactions`: the raise is invisible beyond one log line — `system.cas_mounts` (`StorageSystemContentAddressedMounts.cpp:40-59`) has no floor column and the mount lease carries no reader generation. Two concrete ACs added. Owner deprioritized the mixed 26.6/26.8 coexistence scenarios (lease-loss re-mount, old-node GC behaviour): do not spend time on them.

2026-10-23: decision history in one place. ADR-001 on the draft branch (`docs/antalya-26.8/cas-disk-transactions-26.8/design/ADR-001-atomic-owner-move.md`, accepted 2026-10-20) promised a rolling upgrade behind `ref_move_enabled = 0`; the clean-branch spec §4.3 (2026-10-21) dropped the switch: the first writable 26.8 mount raises the floor, upgrade = stop every 26.6.x first, a pool minted by 26.8 is generation 2 from birth. The code implements §4.3; the third umbrella review (2026-10-23) re-raised the ADR text as an "owner directive". ADR-001 gets a superseded-by note. Also still open from that review: `system.cas_mounts` has no floor column, the WARNING is the only trace.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: StorageSystemContentAddressedMounts.cpp has no min_reader_generation column; Pool/CasPool.cpp:713 logs the raise as the only trace; cas_ref_move_enabled no longer exists in code. Changes: impact:operability. Owner question: Raise the floor at mount (as now) or lazily at the first Move, and is the signal a system.cas_mounts column, a cas_log event, or both?
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the base raises to 3 on writable mount; intent HEAD accepts only floor 4 and moves the irreversible transitions into the offline tool.
Size: S -> M (label updated). Estimate: 2–3 d.
Assessment: size S -> M, estimate 2–3 d (bucket 2-3d), complexity medium, risk medium, certainty high.
Recommendation: rewrite the task: Keep pool-floor visibility and migration audit as the remaining product work, with an explicit release-line decision for the generation-3 mount warning.
Finding: The 26.8 base raises to 3 on mount. Intent HEAD only opens floor 4 and the offline CLI owns both irreversible transitions.
Remaining work: AC1: record the shipped per-line decisions in the task and remove the lazy-`Move`/read-only switch debate from the intent scope. AC3: intent `docs/en/antalya/cas/configuration.md:369` already documents offline activation, but its last-write wording for 26.6.x conflicts with the earlier M6 cutoff in `operations/migration.md:313–330`; align them and reference the decision-4 migration amendment proposed by the November 17 spec §9.1.
Links: CAS-346 delivered generation-2 `Move`. CAS-411 owns historical compatibility test changes. CAS-117 owns any future mixed-version activation contract. The documentation correction can be one stabilization commit.
Owner questions: 1. Should migration audit be retained as structured CLI output, or must it be queryable through a separately designed durable handoff into `system.cas_log`? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-410
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: MAJOR for moving CAS from Experimental to GA (item М3, gate G5: supported storage and upgrade matrix).
What a user meets: The move from 26.6 to 26.8 is offline-only and irreversible: after step M6 26.6 cannot open the pool. Downtime is about `(K + 2B) * L / C`; for 1 million bodies, about 63 min at minimum. There is no policy for future upgrades.
Trigger and evidence: Reasoned and documented; the residual races are described. No observation cited.
Workaround today: None recorded; the move is offline-only.
This task's part: Decides opt-out and observability for the one-way `min_reader_generation` raise at the first 26.8 writable mount. Other tasks of the item: CAS-117, CAS-490.
Needs: Owner decision.
---
<!-- COMMENTS:END -->
