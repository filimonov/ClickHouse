---
id: CAS-625
title: >-
  Soak forensics: find a manifest's history by epoch and build sequence, and
  classify never-referenced leaks
status: To Do
assignee: []
created_date: '2026-12-09 12:14'
updated_date: '2026-12-09 12:15'
labels:
  - 'area:soak'
  - 'area:tooling'
  - 'origin:soak'
  - 'complexity:small'
  - 'risk:low'
  - 'confidence:solid'
dependencies: []
references:
  - >-
    docs/superpowers/reports/2026-12-09-cas-s11-orphan-manifest-after-refused-precommit.md
priority: low
type: task
ordinal: 726000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
**Problem.** The soak forensics cannot explain an unreachable manifest, and the leak verdict reports it like a GC defect.

**Example.** S11 run `w2s11-T-r2` (2026-12-09): `object_lifetimes.json` says "manifest key carries no queryable id" for `.../0000000000000001-0000000000000b20/000001.zst`. The key carries writer epoch and build sequence (`Layout::parseManifestKey`); a join of `ca_events` on `build_seq` gave the whole history in seconds.

**Goal.**
- Forensics parse the manifest key and join `ca_events` on epoch and build sequence.
- The leak verdict names the class "body of a build with no ref-log record" apart from a body the fold should have reclaimed.

**Also.** `soak/preserve.py` has a constant `CATALOG_URL` pointing at `rustfs1`, so the ref catalog dump after the drain fails with a DNS error on every S3 and GCS stand and the soak reports `RESULT=FAIL harness 1`. Take the store endpoint from the stand.

**Also.** The `ca_events` summary is capped at 100000 rows and ended 12 minutes into the run; server logs of sibling runs were unreadable (owner `syslog`, 0-byte archives).

**Provenance.** `tmp/pr3000-rework/results/s11-orphan-manifest.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 For an unreachable manifest the forensics output lists its build events (build_start, manifest_put, precommit, abort) found by epoch and build sequence
- [ ] #2 The leak verdict distinguishes a never-referenced body from a body with a folded removal
- [ ] #3 A soak on an S3 or GCS stand dumps the ref catalog and does not fail on the harness step
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
