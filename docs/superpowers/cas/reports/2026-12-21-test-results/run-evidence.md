# Scenario runs of 2026-12-20 and 2026-12-21: rows that did not pass

Source: the run table the scenario runner appends to `utils/ca-soak/scenarios/RUN_HISTORY.md` and the entries it appends to
`utils/ca-soak/scenarios/BACKLOG.md`. Those appended lines are not committed; this file keeps the rows that carry information.
Tree of the harness: `c2085f4b7e54`. Server build: 26.8.65.20001.altinityantalya. Storage: local RustFS.
The analysis of each row (cause, backlog task, proposed fix) is in the report next to this file (`ru/index.html`, `en/index.html`, data in `gen.py`).

## Counts

| Profile | Verdict | Runs |
|---|---|---|
| dev | fail | 5 |
| dev | inconclusive | 4 |
| dev | pass | 51 |
| dev | skipped | 1 |
| full | fail | 9 |
| full | pass | 38 |

Total: 108 runs. A card that was rerun after a fix of the card or of the harness has one row per run, so the counts are higher than the per-card totals of the report.

## Rows with a verdict other than pass, or with a note

| Finished (UTC) | Card | Profile | Verdict | Run directory | Note of the runner |
|---|---|---|---|---|---|
| 2026-12-20T10:55:07 | S01 | dev | inconclusive | `20261220T105444_S01_seed20261220` |  |
| 2026-12-20T11:00:49 | S07 | dev | skipped | `20261220T110027_S07_seed20261220` |  |
| 2026-12-20T11:34:13 | S23 | dev | inconclusive | `20261220T113113_S23_seed20261220` |  |
| 2026-12-20T11:37:19 | S29 | dev | inconclusive | `20261220T113653_S29_seed20261220` |  |
| 2026-12-20T12:01:33 | S39 | dev | fail | `20261220T114636_S39_seed20261220` |  |
| 2026-12-20T12:06:15 | S40 | dev | pass | `20261220T120133_S40_seed20261220` | quiescence failed: Node(localhost:8124) HTTP 404: Code: 60. DB::Exception: Table default.s40_dedup_outage does not exist. (UNKNOWN_TABLE) (version 26.8.65.20001.altinityantalya) / sql=SYSTEM SYNC REPLICA s40_dedup_outage |
| 2026-12-20T12:15:57 | S46 | dev | pass | `20261220T121322_S46_seed20261220` | quiescence failed: Node(localhost:8124) HTTP 404: Code: 60. DB::Exception: Table default.s46_restart_1 does not exist. (UNKNOWN_TABLE) (version 26.8.65.20001.altinityantalya) / sql=SYSTEM SYNC REPLICA s46_restart_1 |
| 2026-12-20T12:51:46 | S47 | dev | fail | `20261220T121557_S47_seed20261220` |  |
| 2026-12-20T12:59:00 | S53 | dev | inconclusive | `20261220T125835_S53_seed20261220` |  |
| 2026-12-20T13:10:06 | S57 | dev | fail | `20261220T130945_S57_seed20261220` | Node(localhost:8123) HTTP 500: Code: 478. DB::Exception: Unknown storage policy `pol_move`. (UNKNOWN_POLICY) (version 26.8.65.20001.altinityantalya) / sql=CREATE TABLE s57_a (k UInt64, a String CODEC(NONE), b String CODEC(NONE), t DateTime) ENGINE = MergeTree ORDER BY k TTL t + INTERVAL 1 DAY TO DISK 'ca' SETTINGS storage_policy = 'pol_move', min_bytes_...(45 more chars) |
| 2026-12-20T13:10:22 | S58 | dev | fail | `20261220T131006_S58_seed20261220` | Node(localhost:8124) HTTP 500: Code: 478. DB::Exception: Unknown storage policy `pol_local`. (UNKNOWN_POLICY) (version 26.8.65.20001.altinityantalya) / sql=CREATE TABLE s58_a (k UInt64, a String CODEC(NONE), b String CODEC(NONE)) ENGINE = ReplicatedMergeTree('/clickhouse/tables/s58_a', '{replica}') ORDER BY k SETTINGS min_bytes_for_wide_part = 0, min_row...(49 more chars) |
| 2026-12-20T14:43:59 | S47 | dev | fail | `20261220T140050_S47_seed20261220` | cycle K3: the victim never reached fenced |
| 2026-12-20T16:37:25 | S04 | full | fail | `20261220T161548_S04_seed20261220` |  |
| 2026-12-21T01:34:01 | S23 | full | fail | `20261221T004657_S23_seed20261220` |  |
| 2026-12-21T01:43:02 | S28 | full | fail | `20261221T014224_S28_seed20261220` |  |
| 2026-12-21T01:44:23 | S29 | full | fail | `20261221T014302_S29_seed20261220` | S29 RSS grew 2078 MiB while finalizing a part whose non-direct-blob files are ~153 MiB — a large file outside {.bin, marks, primary.idx} buffered in memory via CaInlineWriteBuffer (checklist #3) |
| 2026-12-21T02:33:58 | S37 | full | fail | `20261221T023339_S37_seed20261220` | Node(localhost:8123) HTTP 500: Code: 243. DB::Exception: Move is not possible. Not enough space on 'hot'. (NOT_ENOUGH_SPACE) (version 26.8.65.20001.altinityantalya) / sql=ALTER TABLE s37_ttl MOVE PARTITION ID 'all' TO VOLUME 'hot' |
| 2026-12-21T02:55:31 | S39 | full | fail | `20261221T023535_S39_seed20261220` |  |
| 2026-12-21T03:03:03 | S40 | full | pass | `20261221T025536_S40_seed20261220` | quiescence failed: Node(localhost:8124) HTTP 404: Code: 60. DB::Exception: Table default.s40_dedup_outage does not exist. (UNKNOWN_TABLE) (version 26.8.65.20001.altinityantalya) / sql=SYSTEM SYNC REPLICA s40_dedup_outage |
| 2026-12-21T03:19:54 | S46 | full | pass | `20261221T030800_S46_seed20261220` | quiescence failed: Node(localhost:8124) HTTP 404: Code: 60. DB::Exception: Table default.s46_restart_1 does not exist. (UNKNOWN_TABLE) (version 26.8.65.20001.altinityantalya) / sql=SYSTEM SYNC REPLICA s46_restart_1 |
| 2026-12-21T05:51:35 | S42 | full | fail | `20261221T045420_S42_seed20261220` |  |
| 2026-12-21T09:21:25 | S08 | full | fail | `20261221T072352_S08_seed20261220` | GC dry-run proposed deleting 23369 key(s) NOT in the deletable set (classes={'soak_pool/blobs/ch128/00/0001ee56cbb4ee4accb4b03f0cdd7386': 'reachable', 'soak_pool/blobs/ch128/00/0003dfc82876c0a8963b3dc3a8d39d41': 'reachable', 'soak_pool/blobs/ch128/00/00080f163f12ab0fb01273c26b5c804a': 'reachable', 'soak_pool/blobs/ch128/00/000ad01b11c40b41529962c11a7a32f9': 'reachable', 'soak_pool/blobs/ch128/00/0 |
| 2026-12-21T10:53:33 | S29 | full | fail | `20261221T105218_S29_seed20261220` | S29 RSS grew 2178 MiB while finalizing a part whose non-direct-blob files are ~153 MiB — a large file outside {.bin, marks, primary.idx} buffered in memory via CaInlineWriteBuffer (checklist #3) |

A `pass` row with a note means the scenario passed and the end-of-run quiescence check failed on a table the scenario had already dropped: a defect of the checker, not of the product.
