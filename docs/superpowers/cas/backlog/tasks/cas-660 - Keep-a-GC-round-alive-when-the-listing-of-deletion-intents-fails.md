---
id: CAS-660
title: Keep a GC round alive when the listing of deletion intents fails
status: To Do
assignee: []
created_date: '2026-12-23 00:01'
labels:
  - 'area:gc'
  - 'type:bug'
  - 'source:external-report-20261222'
dependencies: []
priority: high
ordinal: 763000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
One slow `LIST` of `blob-intents/` fails every GC round, so GC deletes nothing in the whole pool and storage grows without limit. `INSERT`, `SELECT` and merges keep working. The visible signs are failed rounds in `system.cas_gc_log` and one error line per round in the server log.

Mechanism (read at `65159a3eefb0`, not reproduced here):
- Each round lists one page of `blob-intents/` to find deletion intents without a GC row (phase `ListDeletionIntents`, `Gc/CasGc.cpp:5282`). The listing comes before the blob deletes, and its failure is not caught, so the round ends.
- The cursor is saved only by a successful round. The next round asks for the same page again.
- One attempt gets `cas_attempt_timeout_ms`, 5000 by default. It is retried until the request window ends.
- `cas_intent_sweep_list_budget_keys` limits only the first page. `CasObjectStorageBackend.cpp` passes `max_keys = 0` for a resumed page, so the store returns its default page (1000 keys) and the rest is dropped.

Any store that needs more than 5 s for one 1000-key page stops GC until the listing gets faster: a loaded self-hosted store, a prefix with many delete markers, a slow link.

External reproduction: 0 of 10+ rounds succeeded after a 1 GB table was dropped. After the cause of the slow listing was removed, the bucket went from 4575 MB to 816 MB.

Options:
- First: do not fail the round on this listing. It only nominates intents. Skip it, log the error, count it, keep the cursor, try again in the next round.
- Second: pass the page size for a resumed page too. A store that ignores `start_after` would then lose the keys past the limit (see the comment at the call), so limit it to stores where resuming is proven.

Workaround (from the code, not run):
- Raise `cas_attempt_timeout_ms`. It is the socket timeout of the CAS `LIST`; the disk's `request_timeout_ms` does not apply to it. The mount check `cas_mount_renew_period_ms + 2 × (cas_attempt_timeout_ms + 2 × connect cap) + cas_lease_safety_margin_ms < cas_mount_lease_ttl_ms` allows less than 12000 ms with the defaults. A larger value needs a longer lease.
  Example: `cas_attempt_timeout_ms = 20000` with `cas_mount_lease_ttl_ms = 60000` (the check needs more than 56000 ms with the other defaults). It helps only if one page takes less than 20 s. After a kill, the server waits longer for the old lease.
- Or make the pages smaller. This needs two settings: `cas_intent_sweep_list_budget_keys` for the first page and the disk's `list_object_keys_size` for the resumed ones.
- A longer `cas_request_window_ms` does not help when every attempt needs more than the attempt timeout: it only adds attempts.

Related: CAS-31 (the same effect from a damaged namespace), CAS-554 (one CAS listing sends many store requests), CAS-29.10 (time limit of a GC round), CAS-472. Source: external fault-injection report, finding 32.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 With a store that fails or times out every LIST of blob-intents/, GC rounds succeed and delete the blobs that are ready (gtest)
- [ ] #2 A skipped listing keeps its cursor, writes an error to the log and is counted in system.cas_gc_log or a ProfileEvents counter
- [ ] #3 cas_intent_sweep_list_budget_keys limits the store request of a resumed page, or the docs say that it does not
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 CAS* gtest gate green (utils/cas-gate); LOGICAL_ERROR expectations are death tests
- [ ] #2 ASan lane green for touched suites
- [ ] #3 Docs updated where user-visible (docs/en/antalya/cas) and the spec if the on-S3 format is touched (frozen since 26.6.4: new version + compatibility path)
- [ ] #4 No fallback paths added; failures propagate
<!-- DOD:END -->
