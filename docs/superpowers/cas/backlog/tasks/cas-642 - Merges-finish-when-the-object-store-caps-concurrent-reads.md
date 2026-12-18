---
id: CAS-642
title: Merges finish when the object store caps concurrent reads
status: To Do
assignee: []
created_date: '2026-12-18 20:14'
labels:
  - 'area:read-path'
  - 'touches:upstream-code'
  - 'impact:availability'
  - 'complexity:medium'
  - 'risk:medium'
  - 'confidence:solid'
  - 'needs:decision'
  - 'origin:ci'
dependencies: []
references:
  - src/IO/ReadBufferFromS3.cpp
priority: medium
type: bug
ordinal: 745000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
A store that caps concurrent reads can deadlock CAS merges. RustFS holds one read permit per `GET` for the whole life of the response body. A merge keeps several blob `GET` streams open and partly read, then opens another `GET`. The store answers `503` after a 5 s wait, and the merge thread retries that `GET` without reading its open streams, so the permits never come back. Every other read of the server fails meanwhile: `DROP TABLE`, `ref_catalog`, manifests. In the regression shard `cas_alter_attach_3` this failed 15-19 scenarios with "CAS write could not be committed ... gave up at the policy deadline".

Evidence:
- RCA of 2026-12-17: `tmp/intro/ci-reds/alter3-rca/RCA.md`. A/B of 21 local runs: `tmp/intro/ci-reds/alter3-ab/AB-REPORT.md`.
- A/B: a store cap of 16 or 24 deadlocks 12 of 12 runs on three builds; caps 64 and 256 pass. All builds issue the same load, so this is not a regression.
- A/B: the existing request cut removes the deadlock. With `disk_connections_soft_limit` 12 and cap 16, 2 of 2 runs pass with `ReadBufferFromS3RequestsCut` at 111k-120k, at the cost of twice the `GET`s. With the default soft limit (5000) the cut never fires.
- The cut is decided only from the client connection group: `ReadBufferFromS3::initialize`, `src/IO/ReadBufferFromS3.cpp:627-638` at `antalya-26.8` `8d82ccf86e4c`. A `503` from the store does not trigger it.
- Blob `GET`s of merges have no cell in `cas_requests_total`: during the deadlock merges look busy, not failing (A/B report, Q3).
- Only the test suite has a workaround: `RUSTFS_OBJECT_MAX_CONCURRENT_DISK_READS=256` in clickhouse-regression PR 188.
- The give-up after about 111 s seen in CI on the `cas-s3-cache` variant was not reproduced locally; its cause is open.

Not in this task: `DROP TABLE` reads each verbatim namespace file in full before deleting it (`ContentAddressedTransaction.cpp:2050`, `getNamespaceFile` returns the body, `Pool/CasPool.h:819`). That turned 807 drops into 9517 slow `GET`s. It is a small fix on its own.

Related: CAS-440 (CI investigation of the same saturation), CAS-127 (client connection pressure of merges), CAS-431 (5-hour `cas_lightweight_delete_3` hang, same hypothesis, not tested). Issue text drafted but not opened: `tmp/intro/ci-reds/issue/ISSUE-alter-attach-store-cap.md`.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A test with a store read cap below the merge demand passes without a policy-deadline failure: local RustFS with a low `RUSTFS_OBJECT_MAX_CONCURRENT_DISK_READS`, or a failpoint that answers `503` above N open reads
- [ ] #2 The rule that releases held streams is chosen and written in the docs (for example: cut requests after a read-admission `503`, or bound the idle time of an open body), and the A/B of the alter-attach scenario is rerun with it
- [ ] #3 `cas_lightweight_delete_3` is rerun with the default RustFS limit and either passes or gets its own cause in CAS-431
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
