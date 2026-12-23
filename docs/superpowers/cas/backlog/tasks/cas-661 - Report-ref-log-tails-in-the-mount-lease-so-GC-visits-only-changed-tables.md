---
id: CAS-661
title: Report ref-log tails in the mount lease so GC visits only changed tables
status: To Do
assignee: []
created_date: '2026-12-23 11:28'
updated_date: '2026-12-23 11:30'
labels:
  - 'area:gc'
  - 'area:formats'
  - 'needs:decision'
  - 'complexity:large'
  - 'risk:high'
  - 'area:mounts'
milestone: m-9
dependencies: []
references:
  - docs/superpowers/specs/2026-11-19-cas-gc-body-delete-zero-proof.md
  - docs/superpowers/specs/2026-11-23-cas-gc-frozen-intake-stop-design.md
priority: medium
type: feature
ordinal: 764000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Every GC round searches for changes instead of being told about them, so its cost grows with the number of tables and of old ref logs, not with the activity.

Today (read at `e7c452ad3d1f`):
- `Gc::enumerateRefPrefix` lists all of `cas/ns/stream/` in every round, also in a round that is then deferred. On otel.demo this was 4.6 million keys and about 1575 s (CAS-29.1).
- A folding round also reads `_ckpt` and probes the next log key of every table: about two requests per idle table.
- `planRefStops` finds the end of each ref log with exact `GET`s, so that the cut covers every record durable at the catalog read.

Proposal:
- Each server writes the ref-log tails of its tables, from memory, into its mount lease object at every renewal. The body already carries one value of this kind, `min_active_build_sequence`.
- At the start of a round GC waits for fresh leases, sees which servers are alive and takes the tails from them. It then folds only the tables whose tail is above the adopted cursor.
- The catalog per server root is a separate step: CAS-540. The tails do not need it, because a namespace name already starts with `server_root_id` and a tail can name the life id.

Rules found so far (reasoning from the code, not modelled):
- One renewal is not enough. The next body may have been built before the round started, with its `PUT` in flight. The second new `seq` seen after the round start is built after it. With `cas_mount_renew_period_ms` = 10000 this adds about 10 to 20 s to a round.
- The tail must include log records that were sent but not acknowledged. Such a record may already be durable.
- An evicted runtime (`CasRefLedger` cache budget) must not lose its tail. "Not in the lease" must mean "not written in this writer epoch".
- A table that is in the catalog but was created after the tails were sampled is "not walked". It is not "proved empty".
- A fenced or expired server, a clean farewell and a server of an older build give no usable tails. GC finds the ends of their logs with exact reads, as today, but only for their tables.
- The proof that a body has no owner (`2026-11-19-cas-gc-body-delete-zero-proof.md`) uses exact reads sent after the catalog read. The new source of tails needs its own argument in place of that step.

Lease size: about 70 bytes per table is an estimate, so 10,000 tables give about 0.7 MB per renewal. Write only the tables changed in this epoch, or put the tails in a separate object. A slow renewal can cost the lease.

The gain needs the global `LIST` gone. It also serves ref-object cleanup (CAS-29.6), the check for a hole in a log (`witnessAbove`), the lost-baseline guard and the strict key check. The table of its consumers is in CAS-29.1.

Compatibility: `decodeMountLease` skips unknown fields, so an older build reads the new lease. No key moves and no pool migration.

Options considered:
1. Tails first, then the catalog per server (CAS-540). Recommended: the first step needs no migration.
2. Both at once as a new pool generation. One transition, a large change, and no gain before the migration.
3. The catalog first. The hot key goes away earlier, but rounds do not get faster.
The order is not decided.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A TLA+ model covers tails from the lease, unacknowledged appends, a lost lease, a leader change and a copy between servers; each rule has a switch that gives a counterexample when it is off
- [ ] #2 Measured: lease body size and renewal time with 1,000 and 10,000 tables; the limit and what happens above it are written down
- [ ] #3 Every consumer of the global LIST has a named replacement, or a decision to drop it
- [ ] #4 Design doc approved: wait rule, tail contents, servers without usable tails, mixed versions, order relative to CAS-540
- [ ] #5 In a pool with many idle tables, the requests of a GC round do not grow with the number of idle tables of live servers
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
