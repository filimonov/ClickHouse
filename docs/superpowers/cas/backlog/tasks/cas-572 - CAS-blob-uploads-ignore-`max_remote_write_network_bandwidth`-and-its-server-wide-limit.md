---
id: CAS-572
title: >-
  CAS blob uploads ignore `max_remote_write_network_bandwidth` and its
  server-wide limit
status: Done
assignee: []
created_date: '2026-11-27 03:30'
updated_date: '2026-11-29 21:58'
labels:
  - 'area:write-path'
  - 'origin:soak'
  - 'confidence:solid'
  - 'complexity:small'
  - 'risk:low'
dependencies: []
references:
  - 'https://github.com/Altinity/ClickHouse/pull/2970'
  - tmp/soak-2970/phase1/REPORT.md
  - tmp/soak-2970/phase1/out/throttle_check.tsv
priority: medium
type: bug
ordinal: 677000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Remote write throttling does not reach blob bodies written to a CAS disk. The settings are accepted and silently ignored, for `INSERT` and for background merges and moves.

Measured 2026-11-27 on the PR 2970 build (`tmp/soak-2970/phase1/out/throttle_check.tsv`), limit 1 MB/s:
- `INSERT INTO FUNCTION s3(...)` of 10 MB: 9.1 s with the query setting and with `max_remote_write_network_bandwidth_for_server`; `RemoteWriteThrottlerSleepMicroseconds` about 9 s.
- CAS `INSERT` of 10 MB: 0.17 s; of 50 MB: 0.43 s; no throttler counter moves.

Cause: `ObjectStorageBackend::blobPublicationWriteSettings` (`CA/Backend/CasObjectStorageBackend.cpp`) builds a fresh `WriteSettings` with only `object_storage_single_attempt_object_creation` and the connect timeout cap. `WriteBufferFromS3` throttles only through `write_settings.remote_throttler`, which `Context::getWriteSettings` fills from the query and server throttlers. The caller's `WriteSettings` does not reach the publication.

Not new in PR 2970.

Fix direction: carry the caller's `remote_throttler` (and the background-operation throttlers for merges and moves) into the blob publication's `WriteSettings`. Check the same for CAS reads (`max_remote_read_network_bandwidth`). Control-plane requests (lease, ref log, catalog) should stay unthrottled: a throttled lease renewal would fence the mount.

Interaction to check: a throttled body upload longer than the S3 request timeout must not look like a stalled request.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A CAS `INSERT` under `max_remote_write_network_bandwidth` uploads blob bodies at the configured rate and moves the throttler counters
- [ ] #2 Merges and moves to a CAS disk obey the server-wide remote write limit
- [ ] #3 Lease renewals and other control requests are not throttled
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
Done in https://github.com/Altinity/ClickHouse/pull/2974 (head b5edc12cfc0, 2026-11-29): blob bodies and S3 staging objects carry the writer's remote_throttler. Measured: 10.6 MB INSERT at 1 MB/s takes 9.7 s; three concurrent INSERTs at a 5 MB/s server limit took 97.3 s for 481 MB (formula 95.2 s) (tmp/soak-2970/guard/REPORT.md, new-scenarios/REPORT.md).
<!-- SECTION:NOTES:END -->
