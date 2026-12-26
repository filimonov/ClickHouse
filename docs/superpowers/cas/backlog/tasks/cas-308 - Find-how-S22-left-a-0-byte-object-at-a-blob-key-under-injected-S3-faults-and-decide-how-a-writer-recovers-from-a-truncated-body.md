---
id: CAS-308
title: Investigate truncated blob objects and decide how writers recover
status: To Do
assignee: []
created_date: '2026-09-26 14:38'
updated_date: '2026-12-26 13:28'
labels:
  - 'user-impact:medium'
  - 'area:write-path'
  - 'area:soak'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:plausible'
  - 'needs:repro'
  - 'needs:decision'
  - 'origin:soak'
  - 'touches:protocol'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'difficulty:medium'
  - 'estimate:1w'
milestone: m-8
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPartWriteTxn.cpp
  - utils/ca-soak/scenarios/cards/s19_s22_clone_fetch.py
  - utils/ca-soak/docker-compose-s3faultproxy.yml
  - utils/ca-soak/scenarios/RUN_HISTORY.md
priority: medium
type: bug
ordinal: 387000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** An insert encountered an empty blob and failed.

**Example.** Fault-injection run `20260707T064805_S22_seed20260707` returned `CORRUPTED_DATA` for a 0-byte object.

**Goal.** Find the cause and decide how to handle a truncated existing blob.

**Details.**
- S22 (injected `503`/`429`/slow faults through the S3 fault proxy, run `20260707T064805_S22_seed20260707`) failed an ordinary INSERT with `CORRUPTED_DATA`: the object at `blobs/f2/f2123bb7…` had size 0, below the blob envelope length.
- The next run on the same binary passed and no later record explains who wrote the 0-byte object.
- The refusal is still in place on both branches (`CA/Pool/CasPartWriteTxn.cpp:408-414`, `ensureBlobPresent`).
- It fails closed, but nothing repairs the body: every later write of the same content fails the same way.
- The body has no edge, so GC never revisits it (CAS-33), and the bad object stays until someone deletes it by hand.
- Candidate origins: the writer's own PUT cut short by the proxy's slow mode, a RustFS commit of a truncated upload, or a staging path that publishes an empty file.
- Any repair that re-PUTs over the bad body changes the blob publication protocol, so it needs a decision first (decision-1: HEAD-before-PUT is not to be optimised away).
- Provenance: utils/ca-soak/scenarios/BACKLOG.md#S22-20260707T064805-1.
- Related: CAS-124 (fsck size check), CAS-33 (edge-less bodies never revisited).
- Verified 2026-09-26 against 66087be0ffb (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The 0-byte object is reproduced under S22's fault modes, or a targeted repro rules out each candidate origin with evidence recorded in `RUN_HISTORY.md`
- [ ] #2 If CAS wrote it, the write path is fixed so no published blob can be shorter than its envelope, with a gtest that injects the fault
- [ ] #3 A recorded decision says what a writer does on a truncated body at its key (refuse and report, or re-publish), and the chosen behaviour has a test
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
2026-12-21 audit of critical and high tasks against `87a4515908ab` (`antalya-26.8` plus PR 3167): open. Evidence: `Pool/CasPartWriteTxn.cpp:438-445` (`ensureBlobPresent`) still throws `CORRUPTED_DATA` when `present->size < blob_header_len`; no repro or `RUN_HISTORY.md` entry in the task notes; deep study 2026-11-22 attributes the run to an unarmed harness (proxy HEAD length defect). Left: AC1 record of the proxy evidence, AC3 recorded decision (refuse and report is today's behavior) with a test; AC2 only if CAS wrote it. Priority high -> medium: the main defect is fixed or has a workaround.

2026-12-23: code is on the local branch `fix/antalya-26.8/cas-backlog-tails` (96a9378a5c36). Criterion 3 is met. Keep open after the merge: the 0-byte object was not reproduced. The `CAS*` unit gate is green on 88cdde0aa2f3, release and ASan.

2026-12-26: the code is in `antalya-26.8` since 2026-12-24: PR 3188 (https://github.com/Altinity/ClickHouse/pull/3188), merge commit `a92b39a03c1f`. The task stays open for the part named in the note above.
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:23
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: Pool/CasPartWriteTxn.cpp:390-405 ensureBlobPresent still throws CORRUPTED_DATA on a body below the envelope length and on a logical-size mismatch, with no repair; no origin finding in RUN_HISTORY.md. Changes: none. Pointers stale: CasPartWriteTxn.cpp:408-414 now :390-405. Owner question: When a writer finds a truncated body at its blob key: refuse and report (today), or re-publish over it (changes the blob publication protocol; decision-1 forbids optimising HEAD-before-PUT away, so this needs an explicit exception)?
---

author: deep-grooming-20261122
created: 2026-11-22 00:57
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the failure matches an unarmed seed INSERT and the next harness commit documents zero-length HEAD forwarding and a separate PUT issue.
Size: M (unchanged). Estimate: 2.5–4.25 d.
Assessment: size M, estimate 2.5–4.25 d (bucket 1w), complexity medium, risk medium, certainty high.
Recommendation: rewrite the task: Record the historical proxy evidence and track true short-body detection and staged-copy validation as explicit, testable cases.
Finding: July failed before arming. The harness fixed false zero HEAD lengths and PUT framing. Current native copy ignores expected size.
Remaining work: For AC #1, record the proxy defects in `RUN_HISTORY.md`. A targeted historical qualification, if still needed, should compare proxied HEAD versus direct HEAD, GET length/digest and token for one fixed key, keeping the prefix and evidence before cleanup. Isolate normal forwarding and each harness regression before exercising the armed modes.
Links: CAS-124 covers reachable-body detection and CAS-33 covers edgeless retention. Neither blocks refusal coverage. Harness framing and refusal regression are separate stabilization candidates once reproduced.
Owner questions: 1. Record refuse-and-report as the supported response (recommended), or open a separate protocol design for repairs? 2.
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-308
---
<!-- COMMENTS:END -->
