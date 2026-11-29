---
id: CAS-424
title: 'Investigate safe CAS support for stores without conditional writes'
status: To Do
assignee: []
created_date: '2026-10-28 08:34'
updated_date: '2026-11-22 00:59'
labels:
  - 'user-impact:medium'
  - 'area:backend'
  - 'risk:high'
  - 'touches:protocol'
  - 'touches:settings'
  - 'confidence:plausible'
  - 'needs:spec'
  - 'needs:decision'
  - 'impact:availability'
  - roadmap
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - grooming-20261121-changed
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:epic'
  - 'difficulty:high'
  - 'estimate:2w'
milestone: m-6
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasObjectStorageBackend.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasBackend.h
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasProbe.h
  - >-
    docs/superpowers/cas/backlog/decisions/decision-7 -
    GC-blob-deletes-move-to-per-object-conditional-bulk-deletes-S3-DeleteObjects-with-ETag-GCS-batch-ifGenerationMatch-Azure-Blob-Batch-If-Match.md
priority: medium
type: feature
ordinal: 527000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**What.** CAS cannot safely mount a store that ignores conditional writes.

**Why.** A writable mount fails the conditional capability probe.

**Goal.** Design a safe, qualified alternative before implementing support.

**Details.**
- A store that does not enforce `If-None-Match`/`If-Match` cannot host a CAS pool today: `Cas::Probe` refuses the mount at open (fail-closed). A proposed third `ObjectStorageBackend::Mode` beside `Native` and `EmulatedSingleProcess` used Keeper locks. The 2026-11-22 review found that proposal unsafe. A delayed request can apply after its session loses the lock; require a proven fence or durable authority before implementation.

- **Earlier proposed mechanism (unsafe; retained for design history)**
- Conditional `write`/`remove`: take a per-key ephemeral lock in Keeper, `HEAD`, compare the ETag with `expected_value`, `PUT`/`DELETE`, release. The incarnation value stays the store's ETag, so the value-implies-content invariant and `supportsListTokens` are unchanged.
- Fence: a Keeper session loss between lock and `PUT` reports the write as `Unresolved`; the original proposal assumed read-back settles that. It cannot fence an old request that applies later; Keeper loss can therefore lead to data loss.
- Replacement for "only the proxy holds the bucket keys": `_pool_meta` records the Keeper ensemble identity at pool creation; a mount through a different ensemble is refused. Two clusters with separate Keepers on one bucket would otherwise defeat the lock.
- `Cas::Probe` in this mode cannot prove store-side enforcement (there is none); it verifies the lock path instead and logs that the pool runs in emulated mode.
- Bulk conditional deletes (decision-7) have no store-side precondition in this mode: either per-key locks around a keys-only batch, or the single-key exact-token path. Pick in the spec.

- **Why not a caching S3 proxy that emulates conditionals.** Only ClickHouse nodes access the bucket, so the proxy's two advantages (S3-API transparency for other consumers, credentials as the fence) are not needed; the proxy adds an HA service in the write path. The proposed `_pool_meta` Keeper binding was intended as a fence without extra infrastructure. It cannot fence delayed requests and must not be treated as sufficient.

- **Open before the spec**
- Which stores are in scope (which MinIO/Ceph RGW versions, others). Decides whether the task is worth doing at all.
- Whether the `Native` capability probe can still run its op battery on a weak store to detect partial support (for example `If-None-Match` honoured, `If-Match` ignored).

- Protocol-adjacent: the step sequence is unchanged, but the primitive's enforcement moves from the store to Keeper, so the spec goes through adversarial review (decision-1 scope).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A pool on a store that fails the native conditional probe mounts writable in the Keeper-serialized mode and passes the CAS gtest gate plus the shared-pool integration test
- [ ] #2 A mount through a Keeper ensemble other than the one recorded in `_pool_meta` is refused
- [ ] #3 Tests prove a delayed `PUT` or `DELETE` cannot violate safety after Keeper session loss. An `Unresolved` result and read-back alone are insufficient.
- [ ] #4 The probe logs the emulated mode at mount and refuses the mode on a store that passes the native probe unless explicitly configured
- [ ] #5 A spec proves the fence and passes adversarial review before implementation.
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
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Backend/CasObjectStorageBackend.h:58 Mode is still { Native, EmulatedSingleProcess }; no Keeper-serialized mode. Changes: size medium -> large (L): new backend mode, Keeper fence, spec with adversarial review, probe changes; complexity:medium looks low; impact:availability; label roadmap. Size: L. Owner question: Which S3-compatible stores (MinIO/Ceph RGW versions) are in scope? That decides whether the task is worth doing.
---

author: deep-grooming-20261122
created: 2026-11-22 00:59
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the feature is absent, but an ephemeral lock and read-back cannot enforce the backend contract after session loss.
Size: L -> XL (label updated). Estimate: 4–7 d design + 15–25 d if feasible.
Assessment: size L -> XL, estimate 4–7 d (bucket 2w), complexity high, risk high, certainty high.
Recommendation: rewrite the task: Gate any production implementation on a design that fences requests at application or keeps uncertain keys blocked until their previous mutations are conclusively settled.
Finding: Keeper expiry releases the lock while a sent PUT or DELETE can still apply. Read-back alone cannot fence the old request.
Remaining work: Make AC5 a separate design milestone. Model pause before send, loss after send, old request apply after successor apply, delete racing a fresh body publication, and concurrent first create through different ensembles. Prefer a storage-enforced fence wherever a target supports it. For a truly unconditional store, proceed only with an exclusive, durable mutation authority and a proof of what can release an unresolved per-key operation.
Links: Decisions 1, 2, 4 and 7 constrain the design. CAS-284 and CAS-284.4 overlap exact-delete capability dispatch. CAS-295 overlaps safe bootstrap and CAS-117 the compatibility admission contract. CAS-276 is a separate multi-process backend effort.
Owner questions: 1. Which provider and versions justify the first qualification, MinIO, Ceph RGW, or another named store? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-424
---
<!-- COMMENTS:END -->
