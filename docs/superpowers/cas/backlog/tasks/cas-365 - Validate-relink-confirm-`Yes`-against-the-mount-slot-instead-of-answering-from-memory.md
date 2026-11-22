---
id: CAS-365
title: >-
  Validate relink-confirm `Yes` against the mount slot instead of answering from
  memory
status: Done
assignee: []
created_date: '2026-10-12 11:51'
updated_date: '2026-11-22 00:58'
labels:
  - 'area:replication'
  - 'area:mounts'
  - 'confidence:plausible'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:done'
  - 'deep-20261122:close-done'
  - 'deep-20261122:certainty-high'
  - 'complexity:trivial'
  - 'difficulty:low'
  - 'risk:low'
  - 'estimate:1h'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp
  - docs/superpowers/cas/2026-10-12-late-request-audit/objects/protocol.md
priority: medium
type: bug
ordinal: 459000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
`CasRefLedger::confirmExactRef` answers `Yes` from in-memory state under `mayMutate`. A late `Yes` alone is harmless (the receiver's `+1` is durable first; `settleEntry` spares `indeg > 0`), but a sender that falsely believes it is the legitimate writer — frozen VM clock (C5), a same-pair twin (C6, see the epoch-monotone task), an epoch reuse (C9) — lets the receiver commit a dangling ref. The next-slot `404` probe is refuted (seals get reclaimed).

Fix (no format change): before `Yes`, `GET` the mount slot and require an ETag this renewer wrote with our `(uuid, epoch)` (~100 lines; single-flight, only on the path to `Yes`). Every foreign actor changes the slot first, so this is clock-free. Alternative: answer after the next successful renew (≤ P latency). `CaRelinkConfirmCore` needs `slotHolder`/`slotEtag` separate from `sFence`, a `ForeignClaim`, and a `SlotRead` in `Gate1Answer`. Details: docs/superpowers/cas/2026-10-12-late-request-audit/objects/protocol.md (C1–C10). Found by the late-request audit of base `d76b59f9295` (`altinity/antalya-26.6-20261008`) on 2026-10-12; harm is inferred from code unless marked verified.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 model extension fails without the slot read and holds with it
- [ ] #2 relink-confirm refuses after a foreign claim even when the local fence still says live (gtest)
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
Same-pair twin fix: CAS-364.

2026-10-13 model (`7096317fc6c`, CaRelinkConfirmCore RESULTS `#cas-365`): slot holder separated from `sFence`, confirm and renewal split into steps. `cur_staleyes` (frozen clock, C5) violates `ConfirmedRelinkNeverDangles` in 13 states; `cur_twin` (C6) too but only before #2512 — on the release line claimMount refuses the same pair, so C6 is unreachable; C9 belongs to CAS-362/363. Fix A (one `GET` of the mount slot on the path to `Yes`, require our (uuid, epoch) and ETag = `last_etag` or the in-flight renewal's `write_attempt_id`, else `Unknown`) green 15.9 M; fix B (answer after the next renewal) green 26.7 M; sabotages red (reused pre-snapshot GET; compare only (uuid, epoch); renewal started before the snapshot). Recommendation A: ~100 lines in `Pool::confirmExactRef` + `slotStillOurs` on runtime/renewer, one GET per Yes, no format change, no clock; breaks the 'zero object-store I/O' contract (update comments in `CasRefLedger::confirmExactRef`, `ContentAddressedExchange.h`). Open: concurrency cap vs single-flight; exposing the in-flight attempt id; which plane admits the GET.

2026-10-14: drop the 'epoch reuse (C9)' vector: epochs no longer repeat across lives for upgraded servers (decommission keeps the counter, PR B).

2026-10-18: draft prepared on fix/antalya-26.6/cas-365-confirm-reads-mount-slot @cfc79da94a9a (base 8fefc27bd625, umbrella-reviewed, gated). Local, not pushed; waits for the owner's read. Report, review and body tmp/noclock/drafts/prep/365/.

Implemented 2026-11-12 on branch `fix/antalya-26.8/cas-late-request-audit-bundle` at `fa1b89d1529` (worktree `cas-pr1`, 40 commits over `be74be9fa7b`). Not pushed, pull request not opened. Gates on that head: release `CAS*` 3005, ASan/UBSan 3009, Fast-test compile, stateless 58 of 58. Design: `docs/superpowers/specs/2026-11-11-cas-pr2-late-request-audit-bundle-design.md`. Measurements: `docs/superpowers/reports/2026-11-11-cas-pr2-late-request-audit-bundle-measurements.md`. Story B: `01e6f7c645d`, `bf8612e3c4c`, `2da4d8c1244`, `a2fe919c1ec`; review fix `821dfb1400a`. Refusal rate: see CAS-461.

2026-11-17: Merged 2026-11-17 as 0aa837e942e into antalya-26.8 (https://github.com/Altinity/ClickHouse/pull/2831). Partly delivered; the task stays open. Delivered in PR 2831 by `894ead31248`: after a ledger `Yes` the pool reads the mount slot once and answers `Unknown` unless it still holds a body this renewer wrote. Open: the model extension (AC1).
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:22
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: 894ead31248 (PR 2831 slot read before Yes) is an ancestor of the checked branch; task note 2026-11-17 says only the model extension AC1 stays open. Changes: none. Would settle it: AC1 model extension (CaRelinkConfirmCore with slot holder and ETag) merged on this branch, and the AC2 gtest not individually located.
---

author: deep-grooming-20261122
created: 2026-11-22 00:58
---
Deep study 2026-11-22. Verdict: done -> done (high), unchanged.
Size: S -> XS (label updated). Estimate: 30–45 min closure.
Assessment: size S -> XS, estimate 30–45 min (bucket 1h), complexity low, risk medium -> low, certainty high.
Recommendation: close as done: On 26.8, the foreign-slot regression is present and the original red/green model evidence is already tracked in the development tree. (status set to Done)
Finding: 26.8 has the live-fence foreign-claim test and archived model red/green. Local 26.6 still confirms from the ledger alone.
Remaining work: Attach the historical model and current regression to the closure record. If the owner wants current-intent model qualification, add matched stale-belief red/green configs against the intent reducer and a delivered-positive witness, separating GET from reply-time ownership comparison. If 26.6 is in scope, adapt the slot proof and port the foreign-claim, same-pair, in-flight-renewal, remount and one-read tests with the replication docs.
Links: CAS-364 closes same-pair admission and CAS-362/CAS-363 address epoch reuse. CAS-461 owns the healthy-renewal refusal rate and any peer reread decision. CAS-170.1 owns broader refusal telemetry. No 26.8 stabilization code commit is needed.
Owner questions: 1. Is shipping this proof on 26.6 still required, or is 26.8 delivery sufficient?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-365
---
<!-- COMMENTS:END -->

## Final Summary

<!-- SECTION:FINAL_SUMMARY:BEGIN -->
Closed by deep grooming 2026-11-22: On 26.8, the foreign-slot regression is present and the original red/green model evidence is already tracked in the development tree. 26.8 has the live-fence foreign-claim test and archived model red/green. Local 26.6 still confirms from the ledger alone.
<!-- SECTION:FINAL_SUMMARY:END -->
