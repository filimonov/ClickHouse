# Ledger: round-3 findings B1..B6

Code at `/home/mfilimonov/workspace/ClickHouse/cas-review-followups` @ `87a4515908ab`. `CA/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.
MAIN = `docs/superpowers/specs/2026-12-21-cas-review-findings-followup-design.md`, EV = `...-evidence.md` (line numbers after the edit).

| Finding | Verdict | Code evidence (opened) | Edit made |
|---|---|---|---|
| B1 settlement-read identity | true | `CA/Backend/CasRequests.cpp:1250-1287` (`observe`: stored cause + `queryStopRequested` + `insideOwed` returns `NotObserved`), `:1432-1437` (`settlingRead` under `OwnerScope::owed`); `src/Disks/tests/gtest_cas_owner_stop.cpp:1181-1226` | MAIN:147-150. Identity pinned on a plain read, an observation outside `owed`, a stream open, a refill; settlement: extend `CASOwnerStop.OwedFailedReadBecomesNotObserved` with a stored `CORRUPTED_DATA` arm (`Unresolved`, `NotObserved`, one read, no reissue) |
| B2 no-commit guarantee vs. commit settlement | true | `CA/Gc/CasGc.cpp:7721-7735` (final `gc/state` replace/create, `orThrow`); `CasRequests.cpp:1612-1616` (`tryMint` gives `Ambiguous`), `:1734-1738` (settling read after ambiguity); `gtest_cas_requests.cpp:1113-1132` (landed write, lost response) | MAIN:49 ("before its commit request"), MAIN:63-65 (no-commit limited to failures before the commit request; failed settlement read of the commit keeps the current outcome, write may have landed), MAIN:103-104 (same note at the settlement bullet) |
| B3 broken mandatory gtests | true | `gtest_cas_gc_pool_statistics.cpp:4095-4119`, `:4150-4172`, `:4250-4280`; `cas_sweep_test_support.h:32-46` (hook inside `Backend::read`); `gtest_cas_directory_probes.cpp:150-170`, `:450-475`; `gtest_cas_gc_live_state.cpp:1785-1806`; `tests/queries/0_stateless/05821_cas_gc_table.sh:44` + `.reference` (full ordered column list of `system.cas_gc`, found by the grep below) | EV:253-254 (two rows: the three pool-statistics assertions; the directory-probes assertion). MAIN:266-267 (A4 tests: `CASGCLiveState.ColumnOrderAndTypes` and the `05821_cas_gc_table` reference gain the two columns; replaces the sentence "A stateless test reads the two columns") |
| B4 second-signal test passes without the second signal | true | `CA/ContentAddressedMetadataStorage.cpp:1142-1187` (`gcStop`: second signal, then `gc_scheduler_mutex`, then `snapshot->stop`); `CA/Gc/CasGcScheduler.cpp:207-222` (`stop` calls `requestStop`); `gtest_cas_gc_teardown_stop.cpp:532-556` | MAIN:219. RUN2 seen asleep behind REBUILD2, holding `gc_scheduler_mutex`, before STOP is released; the stop time must appear before REBUILD2 is released |
| B5 queued-request tests vs. join | true | `CA/Gc/CasGcScheduler.cpp:249-299` (stored flag is the OR at `:296`; returns the caller's `force` at `:299`) | MAIN:256-260. Warning-and-empty assertion limited to rows that take the request; new join test: loop parked, `gc/state` absent or undecodable, `FORCE` then non-`FORCE`, second result forced, both columns 1, one information line; says why the reverse order passes at the base. MAIN:264 drops the now-duplicate "A joined request reports the effective force flag" |
| B6 panel fixture | true | `utils/cas-monitoring/dashboards/sql/cas-sql-overview.json:3837` (overview 30: `statistics_age_s` from `max(statistics_time)`, no generation column); `cas-sql-gc.json:2967` (gc 25 returns `generation` and `stats_age_s`) | MAIN:361. Older generation gets the later `statistics_time`; both panels assert the age of the newer generation; `generation` asserted only for gc 25; "fails for" adds `max(statistics_time)` |

## Line counts

| File | Before | After |
|---|---|---|
| design (MAIN) | 450 | 459 (+9) |
| evidence (EV) | 418 | 420 (+2) |

## B3 grep

- `grep -rn CORRUPTED_DATA src/Disks/tests`: 855 hits; 525 of them are assertion lines (`EXPECT`/`ASSERT`/`expectThrowsCode`/`expectCode`), almost all decode-only format tests that never pass a read verb.
- Injection sites, the relevant cut: `grep -rnE 'Exception\(\s*(DB::)?ErrorCodes::CORRUPTED_DATA' src/Disks/tests` minus assertion lines: 69 hits. Each was opened and classified by where the throw happens and whether the test asserts the code.
- Affected and missing from EV before this edit: 4 assertion sites (`gtest_cas_gc_pool_statistics.cpp` x3, `gtest_cas_directory_probes.cpp` x1), the ones named in the finding. None further.
- Already in EV: `gtest_cas_requests.cpp:2703`, `gtest_cas_part_folder_access.cpp:2074`, `:2366`, `gtest_cas_owner_stop.cpp:2993`, `:3414`, `gtest_cas_ref_writer.cpp:9450`.
- Not affected (examples of each class): throws on writes, bulk removes, publish (`gtest_cas_gc_bulk_delete_fallback.cpp`, `gtest_ca_wiring.cpp:2341`, `gtest_cas_owner_stop.cpp:1751`, `gtest_cas_ref_gc.cpp:110`, `:304`, `cas_test_helpers.h:3299`, `gtest_cas_pool.cpp:2396`); hooks outside a read verb (`gtest_cas_ref_lane_exception_safety.cpp`, `gtest_cas_ref_chunked_flush.cpp:1598`, `gtest_ca_transaction.cpp:1436`, `gtest_cas_mount.cpp:1085`, `gtest_cas_hot_keys.cpp:714`, `gtest_cas_ref_writer.cpp:9037`); fixture helpers after a successful read (`cas_test_helpers.h:1774-1907`, `gtest_cas_protocol_scenarios.cpp:67`, `gtest_cas_ref_wedge_every_attempt.cpp:451`, `gtest_cas_gc_bounded_walk.cpp:326`, `gtest_cas_decommission_catalog_duties.cpp`); read-verb throws whose tests are code-agnostic (`gtest_cas_orphan_manifest_sweep_schedule_gc.cpp` list failures: `EXPECT_THROW(..., DB::Exception)` and one attempt, which the new code keeps; `gtest_cas_ref_gc.cpp:248`, `:279`: caught by `catch (const std::exception &)` at `CasGc.cpp:5851`; `gtest_cas_confirm_exact_ref.cpp:189`: `EXPECT_THROW` generic, `isTransientRecoveryError` lists neither code); non-S3-only branches (`gtest_cas_ref_wedge_every_attempt.cpp:237`, `:340`; the only test using them is under `#if USE_AWS_S3`); stored query causes, rethrown unchanged by the conversion (`gtest_cas_migrate_pool.cpp:3177`, `gtest_cas_blob_indegree.cpp:1237`, `gtest_cas_disks_table.cpp:769`, `gtest_cas_fsck.cpp:1433`); the object-storage probe `gtest_cas_owner_stop.cpp:3470` (`probeSentinel` calls `probeSentinelRaw` directly, not a conversion point).
- Schema pins of `system.cas_gc`: 2 (`CASGCLiveState.ColumnOrderAndTypes`, `05821_cas_gc_table`); both now named in MAIN A4.

## Notes

- Two read-only backups of the spec files before this edit were written to `tmp/rebuild-followup/review/design_before_r3.md` and `evidence_before_r3.md` to produce the diff; they are outside the three files the brief allows. Safe to delete.
- B4: the edit relies on `gcLiveState()->gc_stopped_since`, which `recordStopTime` in `requestStop` sets; the existing test reads the same field.
