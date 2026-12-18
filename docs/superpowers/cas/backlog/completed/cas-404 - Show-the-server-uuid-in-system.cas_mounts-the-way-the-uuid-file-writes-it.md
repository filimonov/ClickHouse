---
id: CAS-404
title: Show the server uuid in system.cas_mounts the way the uuid file writes it
status: Done
assignee: []
created_date: '2026-10-17 03:43'
updated_date: '2026-11-24 20:18'
labels:
  - 'area:mounts'
  - 'complexity:trivial'
  - 'risk:low'
  - 'confidence:solid'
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
  - 'estimate:1h'
dependencies: []
priority: high
type: bug
ordinal: 502000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Found by soak S47 on PR #2574: system.cas_mounts.server_uuid shows the uuid with its 64-bit halves swapped. Uuid file 35578f40-9661-41c4-a18d-426eec6f5a16, table a18d426e-ec6f-5a16-3557-8f40966141c4. Cause: UUID(m.lease.server_uuid) in StorageSystemContentAddressedMounts.cpp builds a DB::UUID from the UInt128 without the half order ClickHouse UUIDs use. Pre-existing (not PR C). An operator matching the table to a uuid file (rejoin, decommission, duplicate-id diagnosis) sees a mismatch. Check every other CAS place that renders server_uuid as a UUID (logs, system tables, refusal texts) for the same mistake.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 system.cas_mounts.server_uuid equals the content of the server's uuid file, pinned by a test with an asymmetric uuid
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
2026-10-18: fix on fix/antalya-26.6/cas-404-cas-mounts-server-uuid @9e8b3dc54d83 (Cas::u128ToUUID); release 2666, ASan 2670. Local, not pushed. Review and body tmp/small-fixes/cas-404/.

2026-10-19: rebuilt as one commit 42985cb11ac2 on 8fefc27bd625. Dropped Cas::u128ToUUID; the column parses u128ToHex with parseFromString<UUID>, the same text codec as toString(ServerUUID::get()). Release CAS* 2666 green, ASan CASListMounts* green, 05295 x2 OK. Local, not pushed. Body tmp/small-fixes/cas-404/pr-body.md.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: StorageSystemContentAddressedMounts.cpp:205 still inserts UUID(m.lease.server_uuid); fix 42985cb11ac2 is on an unpushed 26.6 branch. Changes: size unset -> trivial (XS): one conversion plus an asymmetric-uuid test; fix already written; risk set to low; confidence set to solid; impact:operability; label quick-win; type unset -> bug: type missing; column shows a wrong value. Size: XS.
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> valid (high), unchanged.
Size: XS (unchanged). Estimate: 45–60 min + CI.
Assessment: size XS, estimate 45–60 min (bucket 1h), complexity low, risk low, certainty high.
Recommendation: stabilization PR: Port the display-only fix from local commit `42985cb11ac2` with its SQL regression under a fresh test number.
Finding: Both release lines still swap halves. Archived text-codec patch has a real SQL red/green regression.
Remaining work: In `StorageSystemContentAddressedMounts::read`, construct the column value with `parseFromString<UUID>(Cas::u128ToHex(...))` as in the local patch. Leave the numeric ID, lease/owner formats and identity comparisons intact. Keep audit hex stable. Clarify in `docs/en/operations/system-tables/cas_mounts.md:26` that real lease rows use UUID-file ordering.
Links: No prerequisite or unblock. One stabilization commit. The S47 diagnostic and system-table consumers benefit directly.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-404
---

author: Claude
created: 2026-11-24 20:18
---
Delivered in PR 2941, merged into antalya-26.8 on 2026-11-24 as 5d403850d26 (commit c5b14f9cf40 'Show system.cas_mounts.server_uuid as the uuid file writes it'). New `casServerIdToUuid` parses the id with the codec it was built from; `CASListMounts.ServerUuidRendersAsTheUuidFile` and stateless test `05487_cas_mounts_server_uuid` use an asymmetric uuid. On-store bytes are unchanged.
---
<!-- COMMENTS:END -->
