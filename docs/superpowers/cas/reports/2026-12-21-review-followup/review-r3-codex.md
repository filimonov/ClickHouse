## 1. Blockers

All code references are at `87a4515908ab`. MAIN and EV denote the main spec and evidence appendix respectively.

### B1. The settlement-read identity test cannot pass as specified

**MAIN:144–145** requires the original `exception_ptr` to escape a settlement read.

`CasRequests.cpp:1432–1437` runs settlement inside `OwnerScope::owed()`. In that scope, `observe` consumes the stored query exception and returns `NotObserved` (`:1270–1286`). `gtest_cas_owner_stop.cpp:1181–1226` explicitly pins this behavior.

**Smallest fix:** Test exception identity on an ordinary read and an unowed observation. For settlement, extend `OwedFailedReadBecomesNotObserved` with a stored `CORRUPTED_DATA` cause and assert the existing unresolved result, one read and no reissue.

### B2. The no-commit guarantee includes a read that can follow a successful commit

**MAIN:47–49, 63, 99–101** says a read-boundary failure ends the round before commit and a wrongly failed round commits nothing.

The final `gc/state` write (`CasGc.cpp:7727–7735`) can land despite an ambiguous response. Its settlement read then runs (`CasRequests.cpp:1612–1616, 1734–1738`) and can throw the new error. The adopted baseline has already changed. `gtest_cas_requests.cpp:1113–1132` demonstrates a landed write with a lost response.

**Smallest fix:** Limit the no-commit guarantee to reconstruction failures before the final commit request. Explicitly retain the existing ambiguous-commit behavior for failed settlement reads.

### B3. The specified changes break existing mandatory gtests

**MAIN:90–98, 220–221, 438–440; EV:243–259.** The test inventory misses four assertions affected by the read conversion.

| Existing test file | Assertions requiring adjustment |
|---|---|
| `gtest_cas_gc_pool_statistics.cpp:4104–4119` | Manifest read failure |
| `gtest_cas_gc_pool_statistics.cpp:4155–4168` | Pool-meta read failure |
| `gtest_cas_gc_pool_statistics.cpp:4256–4277` | Prior-seal read failure |
| `gtest_cas_directory_probes.cpp:162–166, 458–472` | Injected manifest GET failure |

The first three injections execute inside `Backend::read` (`cas_sweep_test_support.h:32–46`). All four currently expect `CORRUPTED_DATA`.

A4 also breaks `CASGCLiveState.ColumnOrderAndTypes`, which asserts the complete ordered schema (`gtest_cas_gc_live_state.cpp:1790–1806`).

**Smallest fix:** Add these four error-code assertions to EV’s inventory and the existing schema assertion to A4’s test changes. Preserve the existing failure-message, attempt-count and state assertions.

### B4. The second-signal test passes with the second signal removed

**MAIN:214.** After REBUILD2 parks, the test releases STOP without arranging contention on `gc_scheduler_mutex`.

STOP can therefore reach `snapshot->stop()` (`ContentAddressedMetadataStorage.cpp:1165–1186`), which itself calls `requestStop()` (`CasGcScheduler.cpp:207–212`). REBUILD2 is cancelled even if the second explicit signal was deleted.

**Smallest fix:** Start RUN2 behind the parked REBUILD2 and establish that it holds `gc_scheduler_mutex` before releasing STOP. Require the internal stop timestamp before releasing REBUILD2, following `gtest_cas_gc_teardown_stop.cpp:535–556`.

### B5. The queued-request test contradicts the join transition

**MAIN:239, 251–256.** The table keeps a joined request queued and logs at information level. The test requires a warning and an empty slot for every “Queued” row except failed `start`.

There is also a false-positive case for the effective-force assertion. The base already ORs the stored flag but returns the caller’s flag (`CasGcScheduler.cpp:291–299`). A non-forced request followed by a forced one passes without the return-value fix.

**Smallest fix:** Restrict the warning-and-empty assertion to dropping transitions. For the join, park consumption, use absent or undecodable `gc/state`, queue `true` then `false`, and assert that the second result is forced, both queue columns are 1, and the join produces an information line.

### B6. The panel fixture requires an output that overview 30 does not return

**MAIN:269–271, 352.** The shared fixture expects the newer generation and its age for both panels. SQL overview 30 returns `statistics_age_s` but no generation column (`cas-sql-overview.json:3837–3838`). GC 25 does return `generation` (`cas-sql-gc.json:2967–2968`).

Also, monotonically increasing fixture timestamps let the existing `max(statistics_time)` pass the age assertion without the tuple fix.

**Smallest fix:** Assert the generation column only for GC 25. For both panels, give the older generation the later timestamp and assert the age belonging to the newer generation.

## 2. Remaining gaps from round two

| Finding | Assessment |
|---|---|
| X-10 | **Partly acceptable.** The error-number and retry decisions are sound. The remaining test inventory gap is B3 above. |
| X-14 | **Acceptable.** The failed-start pause is unnecessary given serialized storage admission and the shared queue-closing function. |
| X-15 | **Acceptable for the rejected changes.** Panel 5 and the peak descriptions can stay. The revised fixture still needs B6. |
| X-16 | **Acceptable.** The pool label distinguishes pools, and the existing per-disk renaming convention covers disk copies. |
| X-17 | **Acceptable.** The unchanged rule and documented alias limitation justify the omitted fixtures. |
| X-20 | **Acceptable.** Clean short reads are explicitly outside the main guarantee. |
| X-C4 | **Acceptable for the omitted failed-start test.** The revised suite still has the independent test defects listed above. |

## 3. Verdict

**Ready after the listed fixes.**

The implementation approach is sufficiently specified. The remaining blockers concern the precise failure guarantee, regression-test correctness and mandatory test compatibility. No architectural rework is needed.

Read-only source review. No builds or tests were run.
