---
id: CAS-316
title: Quiesce only tables hosted on each soak node
status: Done
assignee: []
created_date: '2026-09-26 14:47'
updated_date: '2026-12-23 04:26'
labels:
  - 'user-impact:none'
  - 'area:soak'
  - 'area:testing'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
  - 'origin:soak'
  - 'impact:operability'
  - quick-win
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:stabilization-pr'
  - 'deep-20261122:certainty-high'
  - 'difficulty:low'
  - 'estimate:1d'
milestone: m-8
dependencies: []
references:
  - utils/ca-soak/scenarios/framework/lifecycle.py
  - utils/ca-soak/scenarios/framework/checkpoint.py
  - utils/ca-soak/scenarios/cards/s43_same_uuid_recreation.py
  - utils/ca-soak/scenarios/cards/s46_restart_under_gc.py
priority: low
type: bug
ordinal: 395000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** The checkpoint tries to sync tables on nodes that do not host them. It can skip its drain after an exception.

**Why.** S40 creates its table only on ch1; syncing it on ch2 returns `UNKNOWN_TABLE`.

**Goal.** Find tables on each node and sync only hosted replicas. Keep missing tables as errors.

**Details.**
- Current correction: S43 now opts out of table-specific quiescence (`s43_same_uuid_recreation.py:124-125`). Its observations below are historical.
- `quiesce_cluster` runs `SYSTEM SYNC REPLICA <t>` on every node for every table the card passes (`utils/ca-soak/scenarios/framework/lifecycle.py:120-133`). It tolerates only read-only and node-down errors and raises on anything else. The end checkpoint then records "quiescence failed" and skips the drain (`framework/checkpoint.py:33-38`).
- Historically, three cards passed tables that did not fit that shape. S43 creates a plain `MergeTree` on ch1 (`cards/s43_same_uuid_recreation.py:87,149`), so ch1 answers `BAD_ARGUMENTS ... is not replicated`. S46 creates its tables on ch1 only (`cards/s46_restart_under_gc.py:102-112`), and S40 does the same (`cards/s40_insert_dedup_outage.py:57`), so ch2 answers `UNKNOWN_TABLE`.
- The recorded S43 runs from 2026-07-29, S40 runs from 2026-08-31 and the only recorded S46 run carried the anomaly while their status read `pass` (`RUN_HISTORY.md:507,516,532,579,654,705,719`). The end-state checks therefore run without the replication-queue and merge drain they assume.
- Fix: before the loop, read `system.replicas` per node and sync only the hosted replicated tables; still drain the queue and merges for the rest. A table that is missing from every node stays an error.
- u19c's `s40-card-replica-shape` fixes the S40 card alone; this framework fix covers all three.

- Provenance: utils/ca-soak/scenarios/BACKLOG.md S43 records at :3234, :3248, :3269, :3318, :3451, :3488 and S46 at :3502; related S40 records merged into u19c:s40-card-replica-shape. Verified 2026-09-26 against 56bf63c9fa7 (cas-gc-rebuild).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 S43, S46 and S40 dev runs record no `quiescence failed` anomaly and report `quiesce_s`
- [x] #2 A card that passes a table absent from every node still gets a quiescence failure
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: utils/ca-soak/scenarios/framework/lifecycle.py:128-146 still runs SYSTEM SYNC REPLICA per table on every node; no system.replicas lookup there. RUN_HISTORY.md:677 shows the S40 quiescence failure still occurring on 2026-11-19.. Changes: impact:operability; label quick-win. Links: Overlaps CAS-312 (S40 card-only fix).. Pointers stale: lifecycle.py :120-133 is now :128-146..
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: S (unchanged). Estimate: 5–8 h.
Assessment: size S, estimate 5–8 h (bucket 1d), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Discover hosted tables and replicas once per node before running table-specific quiescence commands.
Finding: S43 already opts out. S40 and S46 still sync missing ch2 tables, and the checkpoint continues after quiescence fails.
Remaining work: In `quiesce_cluster`, inventory declared names from local `system.tables` and `system.replicas` in each connection's current database before issuing commands. The HTTP client sends the connection database (`utils/ca-soak/soak/cluster.py:260–276`). Validate cluster-wide presence first, sync only discovered replicas, and issue optimize/TTL commands only on discovered hosts, including plain MergeTree.
Links: Overlaps CAS-312's S40 checkpoint symptom. CAS-312 also owns the replica-kill workload shape and the unused failure flag. CAS-324 owns waiting for inactive-part cleanup and proving scan comparability. No prerequisite.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-316
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
2026-12-23, `utils/ca-soak` in the `cas-gc-rebuild` worktree, not committed yet. S43, S46 and S40 dev runs passed with no `quiescence failed` anomaly and with `quiesce_s` in the report. A table that no node has still fails, by unit test.
<!-- SECTION:FINAL_SUMMARY:END -->
