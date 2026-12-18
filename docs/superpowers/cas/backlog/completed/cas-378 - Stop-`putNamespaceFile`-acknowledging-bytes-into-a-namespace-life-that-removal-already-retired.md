---
id: CAS-378
title: >-
  Stop `putNamespaceFile` acknowledging bytes into a namespace life that removal
  already retired
status: Done
assignee: []
created_date: '2026-10-12 11:52'
updated_date: '2026-11-22 22:27'
labels:
  - 'area:ref-ledger'
  - 'area:write-path'
  - 'confidence:plausible'
  - 'risk:high'
  - 'needs:repro'
  - 'origin:noclock-audit'
  - groomed-20261121
  - 'groom-20261121:done'
  - 'groom-20261121:certainty-medium'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:high'
  - 'estimate:2-3d'
  - '26.6:out-by-freeze'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefCatalog.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Gc/CasNamespaceJanitor.cpp
  - docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w2-ref.md
priority: high
type: bug
ordinal: 472000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
A cold reader observes the catalog row `Live`; removal and drain retire that life before the runtime is inserted; the delayed insertion republishes it. A warm `namespaceLife` then returns the retired life, and `putNamespaceFile` can acknowledge bytes that the dead-life janitor (`Gc/CasNamespaceJanitor.cpp`) later deletes. Acknowledged table-file loss. The ref models make the cold read and the runtime insertion one step. docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/w2-ref.md (finding 1). Found by the codex model-atomicity audit (wave 2) on 2026-10-12; code steps verified by codex, harm as marked.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 interleaving reproduced by a gtest with a hook between the cold read and the runtime insertion, or refuted with the excluding happens-before
- [ ] #2 fix: insertion re-validates the life against the catalog, or the retired life refuses writes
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
2026-10-13 recheck on the release line 2a034cdb374 (docs/superpowers/cas/2026-10-12-late-request-audit/atomicity/wave2-recheck-release-line.md): EXISTS and worse. Cold `acquireReadableRefTableRuntime` sees the row Live at its second catalog GET (no lock); before `acquireRefTableRuntime` takes `ref_queue_mutex`, drop appends the terminal record, GC drains the row, `invalidateRemovedCatalogLife` erases the slot; insertion finds an empty slot with an unchanged fence generation and publishes a runtime for the dead life (same gap on the cold mutable path of `namespaceLife`). Warm `namespaceLife` then returns the dead life with no lifecycle/catalog check: `putNamespaceFile` acknowledges bytes the janitor deletes; inferred: a ref append prepends `NamespaceBirth` (allowed after `Removed`) and a part could be promoted into a swept life. Fix: keep a per-name retirement record in `RefNameSlot` instead of erasing it; cold paths capture it before the first GET and insertion refuses if it moved; warm `namespaceLife` refuses a terminal runtime. Gtest: backend subclass whose `read` callback runs drop + GC drain after the base read (like `MountSlotRaceBackend`).

2026-10-14: PR https://github.com/Altinity/ClickHouse/pull/2570 (branch fix/antalya-26.6/cas-378-retired-life-republish @19b5df85a66): retirement count in RefNameSlot, cold paths capture it before the first catalog read and the insertion refuses if it moved; warm namespaceLife refuses a terminal life. No TLA model covers the in-memory runtime slot; evidence is the gtests (red on base) and two codex reviews.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:19
---
Grooming 2026-11-21. Verdict: done (medium). Evidence: CasRefLedger.h:1053-1063 RefNameSlot.retirements and ColdAdmission capture in CasRefLedger.cpp:755,821,973 match the described fix; gtest_cas_ns_file_incarnation.cpp / gtest_cas_ref_writer.cpp reference them. Changes: none. Would settle it: that the warm namespaceLife refusal of a terminal life and the red-on-base gtest of the cold-read/insert interleaving exist on this branch; PR 2570 head 19b5df85a66 is not an ancestor (ported under o….
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: done -> rewrite (high), CHANGED: the fix and regression tests are in 26.8 and intent HEAD, but the original race remains on the checked 26.6 ref.
Size: S -> M (label updated). Estimate: 1–2 days.
Assessment: size S -> M, estimate 1–2 days (bucket 2-3d), complexity high, risk high, certainty high.
Recommendation: rewrite the task: Keep only the 26.6 backport and its gates open, and record 26.8 as already covered in CAS-436.
Finding: 26.8 has cold retirement and warm terminal guards. The checked 26.6 ref can still reinstall a retired runtime.
Remaining work: Land or refresh PR 2570 on 26.6. Port the retirement check and terminal refusal as a unit with the post-read reader/writer and recovered-terminal tests. Compare the 26.8 follow-ups for pre-erase notification, remote drain recovery, eviction and bounded slot lifetime against 26.6 before choosing the backport range. Keep the retryable exception and the exact-incarnation/pointer checks.
Links: CAS-436 still lists a 2570 port to 26.8. Replace that item with the equivalent commits already present. CAS-379 concerns stale build admission around the same runtime calls and has a separate ownership check.
Owner questions: 1. Which 26.6 patch release should take the backport, or has that line stopped accepting CAS correctness fixes?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-378
---

author: freeze-26.6-20261122
created: 2026-11-22 10:07
---
26.6 feature freeze (2026-11-22): only critical bugfixes are ported to 26.6 (no normal workaround, severe consequences, a broad group of users, an understood and safe fix).
Verdict: does not qualify (fails: broad exposure, understood and safe fix).
Workaround: None.
Consequences: A file acknowledged under a retired namespace incarnation can be deleted by the dead-life janitor (data loss).
Exposure: A narrow race between a cold lookup and namespace removal plus drain, found by a model audit with no field occurrence.
Fix: PR 2570 exists, but the backport range is undecided, 1-2 days, complexity and risk rated high.
Effect on this task: This task is only the 26.6 backport and has no remaining scope: candidate to close (26.8 is covered by CAS-436).
---

author: owner-decision-20261122
created: 2026-11-22 22:27
---
Closed 2026-11-22 by the owner's decision: the whole remaining scope was a port to antalya-26.6, which is feature-frozen (only critical fixes: no workaround, severe, broad, safe).
---
<!-- COMMENTS:END -->
