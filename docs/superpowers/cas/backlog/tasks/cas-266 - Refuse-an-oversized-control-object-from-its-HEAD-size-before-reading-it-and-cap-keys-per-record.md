---
id: CAS-266
title: Bound control-object reads and record key counts
status: To Do
assignee: []
created_date: '2026-08-21'
updated_date: '2026-11-22 01:01'
labels:
  - 'user-impact:medium'
  - 'area:formats'
  - 'area:backend'
  - 'confidence:solid'
  - 'origin:2031-triage'
  - groomed-20261121
  - 'groom-20261121:valid'
  - 'groom-20261121:certainty-high'
  - deep-grooming-20261122
  - 'deep-20261122:rewrite'
  - 'deep-20261122:rewrite-task'
  - 'deep-20261122:certainty-high'
  - 'complexity:medium'
  - 'difficulty:medium'
  - 'risk:medium'
  - 'estimate:1w'
dependencies: []
references:
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Backend/CasObjectStorageBackend.cpp
  - >-
    src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Formats/CasTextFormat.cpp
priority: low
type: enhancement
ordinal: 331000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** A malformed control object can consume excessive memory or CPU during recovery or garbage collection.

**Example.** A record with millions of keys can make duplicate-key checks take quadratic time.

**Goal.** Apply format-aware transport limits and bound keys without changing supported encodings.

**Details.**
- The earlier HEAD premise below is incomplete: native storage uses a bounded single GET, while the emulated read materializes the body (`Backend/CasObjectStorageBackend.cpp:377-385`). `Formats/CasTextFormat.cpp:223` scans prior keys. Preserve same-response identity and decoded-size limits. The earlier proposed test was `size > object_cap`; compressed stored and decoded sizes need separate limits.
- Historical context (corrected above where needed): The earlier review said `Backend::get` knew the object size from HEAD. The emulated path reads the whole body into a `String`
(`CA/Backend/CasObjectStorageBackend.cpp:359`, `readStringUntilEOF`) before `openObject` applies the format's `object_cap`.
An oversized object planted at a control key surfaces as `MEMORY_LIMIT_EXCEEDED` on a GC, mount or recovery thread instead of
`CORRUPTED_DATA`. Only a bucket-credential holder can plant one, so this is robustness, not security.
Second: `JsonObjectReader::nextKey` rejects duplicate keys with `std::find` over `seen_keys` (`CA/Formats/CasTextFormat.cpp:224-226`),
Θ(k²) per record. The `RefLog`/`RefSnapshot` line cap is 64 MiB, so one planted record with millions of unknown keys pins a thread.
CAS-27 bounds known keys with a bitset; unknown keys under `Tolerant` stay unbounded.
Behavior-only, no wire-format change.

Provenance: BACKLOG/formats-and-storage.md#control-object-read-precap-materialization (2031-triage CAS-036); absorbs #sec4-decoder-size-bounds' remaining residue. Related CAS-27 (CAS-27). Verified 2026-09-26 against 8b87aa15d21 (cas-gc-rebuild) and 8d62c314ec1 (altinity/antalya-26.6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A format-aware read refuses oversized stored objects without full materialization and preserves same-response identity; consider an optional cap on `get` or `getControlObject(FormatId, key)`
- [ ] #2 A record with more keys than a per-format cap is refused as `CORRUPTED_DATA`
- [ ] #3 gtests cover both refusals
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
First recorded: 2026-08-21 (c2af49103dc, by 'control-object-read-precap-materialization')
<!-- SECTION:NOTES:END -->

## Comments

<!-- COMMENTS:BEGIN -->
author: grooming-20261121
created: 2026-11-21 08:21
---
Grooming 2026-11-21. Verdict: valid (high). Evidence: cas-pr1 Backend/CasObjectStorageBackend.cpp:376 readStringUntilEOF before any cap; Formats/CasTextFormat.cpp:223 std::find over seen_keys. Changes: none. Links: overlaps CAS-27 (duplicate-key bitset). Pointers stale: backend :359 is now :376; CasTextFormat.cpp :224-226 is now :223.
---

author: deep-grooming-20261122
created: 2026-11-22 01:01
---
Deep study 2026-11-22. Verdict: valid -> rewrite (high), CHANGED: the native path uses a bounded single GET and has no HEAD size to reuse.
Size: S -> M (label updated). Estimate: 3–4 days + gates.
Assessment: size S -> M, estimate 3–4 days (bucket 1w), complexity medium, risk low -> medium, certainty high.
Recommendation: rewrite the task: Split format-aware bounded transport reads from record-key limits and preserve the one-read identity contract.
Finding: Native reads already cap copying globally. Add typed same-response limits, bound emulation, and cap tolerant row keys.
Remaining work: Introduce a stored-size limit derived from `FormatTraits` for materialized types. Keep the raw ceiling for raw formats and a stored zstd bound compatible with supported compressed and raw-repair artifacts, while retaining the decoder's independent decoded-size check. Pass a format-aware limit through `CasOperation` and backend decorators at typed reads, including shared recovery/adoption paths where the type is known.
Links: CAS-27 overlaps the duplicate tracker. CAS-91 owns cumulative candidate-byte admission, which a per-object limit cannot provide. CAS-509 owns manifest boundary regression coverage. CAS-265 shares format reader files independently.
Owner questions: 1. Is the supported compatibility contract limited to project writers and documented repair tools, or must readers accept objects with arbitrary counts of noncritical extension keys within the existing byte caps?
Full notes: docs/superpowers/cas/reports/2026-11-22-backlog-deep-study.md, section CAS-266
---
<!-- COMMENTS:END -->
