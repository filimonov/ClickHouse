---
id: CAS-498
title: "Make GC rebuild usable on local object storage"
status: To Do
assignee: []
created_date: '2026-11-18 11:02'
updated_date: '2026-11-22 10:33'
labels:
  - 'user-impact:medium'
  - 'origin:testing'
  - 'confidence:solid'
  - 'area:tooling'
  - 'complexity:medium'
  - 'impact:operability'
  - 'needs:decision'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:valid'
  - 'deep-20261122:merge'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'risk:high'
  - 'estimate:2-3d'
  - 'ga-20261122:blocker'
  - 'ga-gate:G2'
dependencies: []
priority: medium
type: bug
ordinal: 603000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** GC rebuild requires a read-only disk but must write to the object store.

**Example.** A local store rejects its first write with `readonly (READONLY)`.

**Goal.** Choose a safe offline opening mode and make the supported recovery procedure clear.

**Details.**

- Found while testing `cas-migrate-pool` (branch work/antalya-26.8/cas-blob-intents, report master/.superpowers/sdd/2026-11-17-cas-blob-deletion-intents/task-13-fix1-report.md, item 6). `clickhouse-disks cas-gc-rebuild` refuses a writable disk config ('open the CA disk read-only'); with `<readonly>true</readonly>` on a local object storage its first write fails at once: 'CAS gc lease: the store refused the write: ... readonly (READONLY)'. S3 `readonly` is advisory, so S3 pools are unaffected; the same shape was fixed for `cas-migrate-pool` by dropping the read-only requirement (its protection is the deferred pool open). `cas-gc-rebuild` mounts nothing either? to be checked: it takes the GC lease, so the decision differs.
  Also: on a freshly migrated pool `cas-gc-rebuild` refuses with 'another GC leader holds the lease' until a server's background loop has taken the lease (owner 0 after migration; `acquireOrRenewLease` with allow_steal=false). `cas-drop-member` keeps the same read-only requirement: check it too.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Decision recorded: which protection keeps cas-gc-rebuild (and cas-drop-member) from acting as a pool member, and whether the read-only requirement stays
- [ ] #2 The command completes on a local-object-storage pool, or the docs say it is S3-only, with a test either way
- [ ] #3 A freshly migrated pool: the documented order of rebuild versus first server start is tested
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
Grooming 2026-11-21. Verdict: valid (high). Evidence: programs/disks/CommandCaGcRebuild.cpp:23-52 still requires a read-only-opened disk and errors 'open the CA disk read-only'; task reports the local store then refuses the first lease write. Changes: label area:tools -> area:tooling; size unset -> medium (M): needs a protection decision (AC #1) plus change and tests; risk set to medium; impact:operability; label needs:decision; type unset -> bug: the tool cannot complete on a supported pool kind. Size: M. Owner question: Which protection keeps cas-gc-rebuild and cas-drop-member from acting as a pool member, and does the read-only requirement stay (as cas-migrate-pool dropped it)?
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: M (unchanged). Estimate: 2–3 days incremental.
Assessment: size M, estimate 2–3 days (bucket 2-3d), complexity medium, risk medium -> high, certainty high.
Recommendation: merge into CAS-506: Use the exclusive rebuild work to deliver local support and verify the migrated-pool startup order, and track the CLI decommission transport fix separately if needed. (merge target: CAS-506; no status or dependency changed, the merge is for the owner)
Finding: Local read-only blocks both CLI write paths. HEAD now accepts lease (0,0) before first GC.
Remaining work: Reuse pre-start standalone dispatch for an explicit existing-pool admin open, keeping ordinary startup, probe and own member claim out of both CLI runs. Require a writable transport, retain the native bounded control-plane profile and validate the existing floor and identity. Rebuild should use CAS-506's exclusive admission before taking GC authority, carrying readable holds under exact-token adoption and refusing unproven authority.
Links: CAS-506 owns exclusive rebuild and the history case. CAS-499 overlaps local backend hardening without supplying multi-process authority. CAS-410 overlaps migration CLI admission and docs.
Owner questions: 1. Should `cas-drop-member` gain exclusive local CLI support with this work, or document a native-only CLI and keep local decommission on the in-process SQL path?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-498
---

author: ga-review-20261122
created: 2026-11-22 10:33
---
GA review 2026-11-22: BLOCKER for moving CAS from Experimental to GA (item Б2, gate G2: no GC state that cannot be repaired).
What a user meets: GC stops on a damaged bookkeeping record and nothing repairs it: the docs say for 7 failure classes (`GC bookkeeping is corrupt`) "No repair for these refusals is available in this build", and the only advice is to recreate the pool. `cas-gc-rebuild` itself refuses with `another GC leader holds the lease` even when the leader is stopped, and on any pool where GC ever ran after `cas-migrate-pool`, that is on every pool upgraded from 26.6.
Trigger and evidence: Observed: the rebuild refusal on a migrated pool (LEDGER 2026-11-19 17:24); issue #2659 twice on 26.6.4 (leak of `stale_edge` blobs, fixed only by rebuild). Corrupt bookkeeping has not been observed at users. In July one unreadable `_ckpt` stopped deletes pool-wide for 4.6 h with 764k unreachable objects (that cause is fixed).
Workaround today: None; only recreate the pool and move the data.
This task's part: The report adds it to CAS-506 for pools on local object storage, where rebuild needs a read-only disk. Other tasks of the item: CAS-506, CAS-141, CAS-32, CAS-31.
Needs: The work, together with CAS-506.
---
<!-- COMMENTS:END -->
