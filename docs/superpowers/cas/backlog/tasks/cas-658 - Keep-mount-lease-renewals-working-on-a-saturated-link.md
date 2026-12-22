---
id: CAS-658
title: Keep mount-lease renewals working on a saturated link
status: To Do
assignee: []
created_date: '2026-12-22 14:45'
labels:
  - 'area:mounts'
  - 'type:bug'
  - 'source:external-report-20261222'
dependencies: []
priority: high
ordinal: 761000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
On a saturated link to the object store, mount-lease renewals fail to connect, the lease runs low, and every write on the server pauses and then fails with code 210. No store outage is needed: one large upload, merge or scan on a slow link is enough.

Mechanism (read at `6467b3f2f251`, same constants at tag `v26.8.39.20001.altinityantalya`):
- Renewals, ref-log appends and blob uploads share one HTTP connection pool per endpoint.
- The default S3 keep-alive is 5 s and a renewal comes every 10 s, so an idle connection has expired and a renewal usually opens a new TCP connection.
- The connect cap of control requests is frozen from the disk's `connect_timeout_ms`, 1000 by default (`freezeConnectTimeoutCapMs`, `ContentAddressedMetadataStorage.cpp`). One second is also the first TCP SYN retransmit time, so one lost SYN on a full queue fails the attempt (inferred).
- With a 40 s lease, writes pause when less than 16 s is left, about 14 s after a renewal falls due.

External reproduction (1 Mbit/s link): a 4 MB `INSERT` failed after 35 s; 8 connect attempts about 1.1 s apart all timed out; inserts failed while one 19 MB merge uploaded; a one-row insert failed during an 11.5 MB `SELECT` scan on a limited downlink.

Not the same as issue 2332 (local port exhaustion); only the symptom is shared. The tested image did not have PR 2974, so bandwidth limits did not pace CAS uploads there.

Options:
- Small, CAS only, first: an own connect cap for control requests, at least 3 s (two SYN retransmit times), validated by the same budget inequalities. Cost: in a real outage writes pause earlier.
- Medium: a warm, dedicated connection for control requests, kept alive by the renewal itself. CAS-owned session, or a new group in `HTTPConnectionPool`.
- Large: CAS-405.2, a paused write waits for the renewal instead of failing, and a finished upload is kept.
- Docs now: the workaround below in `troubleshooting.md` and `configuration.md`.

Test stand: one server, `tc` 1 Mbit/s uplink with a deep queue, a 4 MB insert ten times; count write pauses and failures before and after; `tcpdump` for SYN retransmits.

Workaround today (from code arithmetic, not run): `connect_timeout_ms` about 3000 and `http_keep_alive_timeout` 30 on the disk; `max_remote_write_network_bandwidth_for_server` below the link speed; a longer lease.

Related: CAS-405, CAS-405.2 (symptom), CAS-573, CAS-283. Source: external fault-injection report of 2026-12-22, finding 13; analysis in `tmp/vz-feedback/REPORT-B.md` (master worktree, not committed).
<!-- SECTION:DESCRIPTION:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
