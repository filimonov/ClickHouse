# Step 8 inventory: output of CAS commands

Read-only study. Code: `cas-pr1`, branch `work/antalya-26.8/cas-observability`, head `31dacca3263c`.
`CAS/` = `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. `ISQ` = `src/Interpreters/InterpreterSystemQuery.cpp`.
Counts come from untruncated `grep -c` over `*.sh *.sql *.reference *.py` (tests), `*.cpp *.h` (gtests), `*.md *.mdx` (docs). Debris files (`*.stderr`, `*.tmp`) are excluded.

## 1. Inventory of outputs

Statements: `SYSTEM CAS` has seven types (`src/Parsers/ASTSystemQuery.h:172-178`, dispatched at `ISQ:1145-1189`). No mount, unmount or DROPNS statement exists (the 05019 test comment says MOUNT/UNMOUNT were removed). `ON CLUSTER` runs return the DDL-worker status table, not the rows below (`ISQ:376-378`; docs say `outcome` is node-local only, `debugging.md` "SYSTEM CAS GC RUN").

| # | Output | Cols | Defined at | Rows |
|---|---|---|---|---|
| O1 | `SYSTEM CAS GC RUN [disk]` | 23 | `ISQ:2538` `contentAddressedGcRoundColumns`, row `ISQ:2580`, outcome word `ISQ:2573` | 1 per disk |
| O2 | `SYSTEM CAS GC REBUILD [FORCE] disk` | 13 | `ISQ:2608`, row `ISQ:2631`, run `ISQ:2705` | 1; a refusal throws, no row |
| O3 | `SYSTEM CAS FSCK disk` | 28 (`disk` + 27) | `ISQ:2649`, row `ISQ:2657`, fields `CAS/Tools/CasFsck.cpp:2076` `kFsckFields` | 1 |
| O4 | `SYSTEM CAS DROP POOL MEMBER 'srid' FROM DISK 'd'` | 11 | inline `ISQ:1205-1217` | 1 |
| O5 | `cas-fsck` (clickhouse-disks) | 36 `key=value` + `dedup_ratio` + `partial`/`reason`; notes; `--detail` TSV | `CasFsck.cpp:2159` `formatFsckSummary`, `programs/disks/CommandFsck.cpp:112,223` | 1 line + notes + rows |
| O6 | `cas-gc-rebuild` | 10 `key=value` on one line + `refusal=` | `programs/disks/CommandCaGcRebuild.cpp:62-69` | 1 line |
| O7 | `cas-drop-member` | 10 `key=value` lines + `warning=` lines | `programs/disks/CommandCaDropMember.cpp:51-62` | lines |
| O8 | `cas-gc-dryrun` | 3 header keys + TSV rows + refused block | `CAS/Gc/CasGc.cpp:5942` `DeletePreview::writeTo` | lines |
| O9 | `cas-migrate-pool` | 13 `key=value` on one line + progress lines | `CAS/Tools/CasMigratePool.cpp:1018` `formatMigratePoolSummary`, `CommandCaMigratePool.cpp:62-68` | lines |
| O10 | `cas-inspect` | JSON per object kind | `CAS/Tools/CasInspect.cpp` (`caInspectToJson`) | 1 doc |

No result set: `SYSTEM CAS FORGET`, `GC STOP`, `GC START` (`ISQ:2773,2798,2822` return void).
`CAS/Tools/` holds the engines of O5, O7, O9, O10 (`CasFsck`, `CasDecommission`, `CasMigratePool`, `CasInspect`); there is no separate binary.

### Who reads each output (counts: files / hits)

| Output | gtests | stateless | integration | docs | tooling |
|---|---|---|---|---|---|
| O1 statement | 1/1, parser 1/6 | 18/42 | 13/24 | 2/7 | ca-soak 15/34, yardstick 3/9 (ignores the row, reads `cas_gc_log`) |
| O1 columns | 0 | 9 tests by list: `04290`, `04295`, `05023`, `05024`, `05217`, `05388` read `pending_condemned`; `05020` reads `pending_*`; `05486` reads `acquired_lease`, `entries_*`; `05815` reads `acquired_lease`, `deferred`, `outcome` (`.reference` pins `Deferred`/`NotALeader`/`Success`) | `test_cas_cross_table_copy_gc` (`:55-62`, `:194`), others by crude grep only | `debugging.md`, `system.mdx` | ca-soak `intents.py:695-702,932-940`, `convergence.py:54` (read `acquired_lease`, `deferred`, `round`, `pending_retired`) |
| O2 | 2 files / 3 (+ `clamped_shards` asserted `== 0` at `gtest_cas_gc_rebuild.cpp:513,1232`) | 2/9 (access only) | 1/2 | `system.mdx`, `debugging.md` | ca-soak 1/1 |
| O3 SQL | `gtest_cas_fsck.cpp` 1 file (`runFsckNow`); struct fields in 7 files / 141 | 10/20; `05020.reference` pins all 28 headers; `04290`, `04295`, `05023` read `unreachable`, `dangling` | 5 files: `test_cas_replicated_relink:238`, `test_cas_cross_table_copy_gc:263` (own copy of the hard-finding list at `:65`), `test_cas_early_commit_restart:64`, `test_cas_blob_intent_migration:406`, `test_cas_request_window:1650` | `system.mdx`, `debugging.md:268` | ca-soak 2/6 |
| O5 | 6 files / 18 | 3/8 | 6/11 | 1/4 | ca-soak 19/57; parser `soak/soak/fsck.py:92` |
| O4/O7 | 3 files / 97 (report struct), parser 1/7 | 3/7 (access, grammar) | `test_cas_drop_pool_member` 15 column hits | `mounts-and-leases.md:399-402`, `troubleshooting.md:33`, `migration.md:521-552`, `system.mdx:738` | ca-soak 4 files / 16 (`s45`, `s47`) |
| O8 | 4/9 | 0 | 2/8 | `debugging.md:401`, `garbage-collection.md:1326` | ca-soak 14/56 |
| O9 | 2/19 | 0 | 2/3 | `migration.md` | none |
| O10 | 2/5 | 0 | 0 | 0 | ca-soak 1/3 |

`cas-grafana` and `cas-yardstick` read none of the command outputs (their `entries_*` hits are stale `*.exported.json` queries on `cas_gc_log`). Unverified: per-file column readers in integration tests other than the cross-table one.

## 2. Column tables

Proposed names follow the log vocabulary (`blobs_*`, `manifests_*`, `namespaces_*`, `*_bytes`, `is_*`, `*_microseconds`, PascalCase labels). Where the logs already carry a name for the same fact, the proposal is that name. Action: K keep, R rename, T retype, D drop, S split, M merge.

### O1 `SYSTEM CAS GC RUN` (`ISQ:2538-2605`, `RoundReport` at `CAS/Gc/CasGc.h:147`)

| Current | Type | Meaning | Log twin | Proposed | Act |
|---|---|---|---|---|---|
| `disk` | String | disk name | `disk_name` | `disk_name` | R |
| `acquired_lease` | UInt8 | this node led | `status`/`reason_code=NotLeader` | drop; `status`+`reason_code` carry it | D |
| `deferred` | UInt8 | round re-adopted the seal, no fold | `status=Deferred` | drop | D |
| `round` | UInt64 | round number; set on deferred rows, 0 when not leader | `round_number` | `round_number` | R |
| `candidates_marked` | UInt64 | retired entries written this round (`CasGc.h:157`) | none (the log dropped it) | `blobs_candidate_rows_written`, or drop | R/D |
| `objects_deleted` | UInt64 | blob deletes answered `Removed` | `blobs_deleted` | `blobs_deleted` | R |
| `objects_absent` | UInt64 | answered `Gone` | `blobs_already_absent` | same | R |
| `objects_replaced` | UInt64 | answered `Mismatch` | `blobs_replaced` | same | R |
| `objects_spared` | UInt64 | rows dropped, blob referenced again | `blobs_spared` | same | R |
| `manifests_deleted` | UInt64 | manifest delete requests that returned | same | same | K |
| `entries_condemned` | UInt64 | newly condemned this round | `blobs_condemned` | `blobs_condemned` | R |
| `entries_intent_confirmed` | UInt64 | rows committed `pending` | `blobs_scheduled_for_deletion` | same | R |
| `entries_bodies_deleted` | UInt64 | body deletes that got any answer (`CasGc.h:168`) | `blob_deletes_answered` | `blob_deletes_answered` (the current name says "deleted"; it is "answered") | R |
| `entries_body_delete_failed` | UInt64 | failed `HEAD`, delete or refused enqueue | `blob_delete_failures` | same | R |
| `fence_outs` | UInt64 | mounts fenced by the heartbeat floor | `mounts_fenced` | `mounts_fenced` | R |
| `anomalies` | UInt64 | count of fold anomalies | `anomalies` | K | K |
| `pending_candidates` | UInt64 | gauge: `candidate` rows remaining | none | `blobs_candidate` | R |
| `pending_condemned` | UInt64 | gauge: candidates + retired; 6 stateless tests poll it for 0 | none | `blobs_in_pipeline` (keep one drain gauge) | R |
| `pending_retired` | UInt64 | gauge: `pending` + `standing` rows | `blobs_pending_delete` (possibly the same quantity; unverified) | `blobs_pending_delete` | R |
| `entries_graduated` | UInt64 | copy of `entries_intent_confirmed` (`ISQ:2563-2568`) | removed from the log | drop | D |
| `entries_redeleted` | UInt64 | copy of `entries_bodies_deleted` | removed from the log | drop | D |
| `entries_redelete_failed` | UInt64 | copy of `entries_body_delete_failed` | removed from the log | drop | D |
| `outcome` | String | `NotALeader`, `Deferred` or `Success` only (`ISQ:2573-2578`); a failure throws | `status`, `reason_code` | `status`, `reason_code` (same `Enum8` as `cas_gc_log`) | S |

Population notes:
- `candidates_marked` and `entries_condemned` are two different counters; `migration.md:449` maps both to `blobs_condemned` of the log.
- `pending_*` are gauges, the other counters are this-round deltas. They sit in one row without a marker. Gauges read 0 on a non-leader or deferred row, so 0 means "unknown" there (`ISQ:2557-2559`).
- Missing facts: `round_attempt_id` (join key to `cas_gc_log`; `RoundReport` does not carry it), `duration_microseconds`, `is_deletion_suppressed`, `namespaces_held`/`_in_frontier`/`_proven` (`CasGc.h:175-178`, in the log only).

### O2 `SYSTEM CAS GC REBUILD` (`ISQ:2608-2646`, `RebuildReport` at `CasGc.h:118`)

| Current | Meaning | Log twin (`GCStateRebuild` counters, `CasGc.cpp:5927-5937`) | Proposed | Act |
|---|---|---|---|---|
| `disk` | | `disk_name` | `disk_name` | R |
| `performed` | always 1 in SQL (refusal throws at `ISQ:2721`) | none | drop | D |
| `round` | minted round | `round_number` | `round_number` | R |
| `generation` | minted generation | `gc_generation` | `gc_generation` | R |
| `namespaces` | distinct namespaces seen (`CasGc.cpp:5813`) | `namespaces_read` | `namespaces_read` | R |
| `shards` | gc shards (`CasGc.cpp:5724`) | `gc_shards` | `gc_shards` | R |
| `committed_refs` | | `refs_committed` | `refs_committed` | R |
| `live_precommits` | | `precommits_live` | `precommits_live` | R |
| `unowned_alive_manifests` | over-protected manifests | `manifests_unowned` | `manifests_unowned` | R |
| `edges` | blob references emitted | `blob_references` | `blob_references` | R |
| `clamped_shards` | declared, never incremented: grep finds no `++` or `+=` in `src`; always 0 | logged as `namespaces_held` (wrong noun, always 0) | drop here and in the log | D |
| `virgin_by_enumeration` | no seal found | `is_baseline_absent` | `is_baseline_absent` | R |
| `adopted_seal_generation` | generation the holds came from; 0 = none | `gc_generation` is the new one, so no twin | keep, `adopted_gc_generation` | R |
| missing | | `is_forced` | add `is_forced` | add |

`cas-gc-rebuild` (O6) prints 10 of these 13 (no `virgin_by_enumeration`, `adopted_seal_generation`) and prints `refusal=<text>` before throwing (`CommandCaGcRebuild.cpp:69`). SQL prints no refusal row.

### O3 `SYSTEM CAS FSCK` and O5 `cas-fsck`: column map

Types: all 27 SQL columns are `UInt64`; `intents_verified` is a summary-only 0/1. Position = SQL order (`sql_position`, `CasFsck.cpp:2076-2116`).

| Summary key | SQL column | Meaning, population | Proposed | Act |
|---|---|---|---|---|
| `reachable` | `reachable` | distinct blobs a live ref names and the store holds | `blobs_reachable` | R |
| `dangling` | `dangling` | missing blobs plus missing or mismatched manifest bodies (`CasFsck.cpp:1255,1273`), so not blobs only | `blobs_missing` + `manifests_missing` | S |
| `unreachable` | `unreachable` | present blob bodies no ref names, plus orphan manifest debris (`:1619`, `:1965`); a sum, not a partition (see section 3) | `blobs_unreferenced` | R |
| `pending_gc` | `pending_gc` | unreferenced bodies with `candidate` or read-confirmed `pending` row | `blobs_pending_delete` | R |
| `awaiting_gc` | `awaiting_gc` | unreferenced, edges still in the snapshot, or GC never ran | `blobs_awaiting_fold` | R |
| `unaccounted` | `unaccounted` | outside the GC view, plus malformed keys under `blobs/` (`:1625`), plus the `default:` arm (`:1736`) | `blobs_unaccounted`; split malformed keys | R/S |
| `stale_edge` | `stale_edge` | `detail` mode only; SQL never runs `detail`, so the column is always 0 | `blobs_stale_edge`; NULL when not measured | R/T |
| `stale_edge_superseded` | none | candidates a later read no longer shows | `blobs_stale_edge_superseded` | R |
| `corrupted_runs` | `corrupted_runs` | refused GC runs or fold seals | `gc_runs_corrupted` | R |
| `chain_broken` | `chain_broken` | namespaces with a proven ref-log hole | `namespaces_chain_broken` | R |
| `unchecked` | `unchecked` | namespaces the walk could not prove either way; not a finding | `namespaces_unchecked` | R |
| `lifeless_keys` | `lifeless_keys` | keys no `Layout` parser accepts, ambiguous catalog lives | `keys_unparsable` | R |
| `janitor_pending` | `namespace_janitor_pending` | two names, one fact | `namespace_objects_janitor_pending` (one name for both surfaces) | R |
| `janitor_pending_bytes` | `namespace_janitor_pending_bytes` | stored bytes of those objects | `..._stored_bytes` | R |
| `janitor_pending_lives` | `namespace_janitor_pending_lives` | distinct life ids | `namespaces_janitor_pending` | R |
| `ref_records_walked` | `ref_records_walked` | ref-log records read and proved | `ref_records_walked` | K |
| `physical_bytes` | `physical_bytes` | stored bytes of listed blob bodies plus all intent objects; manifests and markers excluded (section 3) | `stored_bytes_listed` and `intent_stored_bytes` | S |
| `referenced_logical_bytes` | same | payload bytes (`blob_size`), summed once per reference (`:1292`) | `referenced_payload_bytes` | R |
| `distinct_blobs` | same | size of the reference set, set before the existence check (`:1422`): includes missing blobs | `blobs_referenced` | R |
| `total_blob_refs` | same | blob entries over every walked manifest (`:1291`) | `blob_references` (same noun as O2) | R |
| `dedup_ratio` | none | `total_blob_refs / distinct_blobs`, a count ratio, text only | derivable; drop from the line | D |
| `intents_listed` | `intents_listed` | intent keys that parse | `intents_listed` | K |
| `intent_current`, `intent_replaced`, `intent_body_gone` | none | verified scans only | `intents_current` etc. (plural, as `intents_listed`) | R |
| `intent_malformed`, `intent_unread` | same | hard findings | `intents_malformed`, `intents_unread` | R |
| `pending_without_intent` | same | hard finding | `blobs_pending_without_intent` | R |
| `pending_intent_absent`, `pending_token_rejected` | same | informational | `blobs_pending_intent_absent`, `blobs_pending_token_rejected` | R |
| `standing_present` | same | informational | `blobs_standing_present` | R |
| `intents_verified` | none | 0/1 | `is_intents_verified` | R/T |
| `legacy_marker` | same | `.meta` debris | `legacy_markers` (as `legacy_markers_deleted`) | R |
| `legacy_markers_deleted`, `_changed` | none | fix run | keep | K |
| `stalled_creating`, `creating_unproven` | none | summary only; SQL never reads slots | `namespaces_creating_stalled`, `_unproven` | R |
| `partial`, `reason` | none | partial scan flag and free text (`CasFsck.cpp:2171`) | `is_partial`, `reason_code`; free text out of the line | R/S |

### O4 / O7 `DROP POOL MEMBER` (`DecommissionReport`, `CAS/Tools/CasDecommission.h:19`)

| SQL column (`ISQ:1205`) / `cas-drop-member` key | Meaning | Log counter (`CasDecommission.cpp:361-371`) | Proposed |
|---|---|---|---|
| `server_root_id` (first column, not `disk`) | victim | `target_server_root_id` | `target_server_root_id`, then `disk_name` |
| `namespaces_removed`, `namespaces_already_removed`, `namespaces_pending_gc` | | same | K |
| `committed_refs_removed` | | `refs_removed` | `refs_removed` |
| `precommits_removed` | | same | K |
| `manifest_debris_removed` | | `manifests_deleted` | `manifests_deleted` |
| `staging_objects_removed` | | `staging_objects_deleted` | `staging_objects_deleted` |
| `mountpoint_objects_removed` | | `mount_objects_deleted` | `mount_objects_deleted` |
| `member_retired` (SQL UInt8; CLI prints `true`/`false`) | verified retirement | `status` (`Ok` / `Failed`+`RetirementUnverified`) | `status`, `reason_code`; keep `is_member_retired` |
| `warnings` (String, joined by `; `) | several facts in one cell | count only | `warnings` as `Array(String)`; the count is derivable |
| not printed: `edge_deltas_emitted` | sum of two others | none | leave out |

CLI order differs from SQL (`namespaces_pending_gc` 4th vs last).

### O8 `cas-gc-dryrun` (`CasGc.cpp:5942-5962`, `PreviewEntry` at `CasGc.h:549`)

| Current | Meaning | Proposed |
|---|---|---|
| `preview_deletes=N` | rows below | `blobs_previewed` |
| `snapshot=none\|adopted` | 2 of the 4 verdicts; the other two throw | `is_snapshot_adopted` or keep word set |
| `gc_shard_deletes=<shard>:<count\|refused>` | one line per shard; a count and a refusal in one cell | `gc_shard` and `blobs_previewed`, status per shard |
| TSV `reason`, `key`, `size` | `reason` is lowercase `unreachable\|standing\|pending\|candidate`; `size` is stored size incl. envelope, but for `standing` the expected intent record size (`CasGc.h:555-559`) | `blob_state` (PascalCase), `object_key`, `stored_bytes` |
| `refused_shards=N`, `refused<TAB>text` | free text; the word `refused` is also a `reason` value | one row per shard with `status=Failed`, `reason_code` |

### O9 `cas-migrate-pool` (`MigratePoolReport`, `CasMigratePool.h:38`)

Names are step counters (`M1`..`M9`), unreadable without the tool's design. `floor_read` = `min_reader_generation` read (`CasMigratePool.cpp:166`); `floor_raised` prints 0/1 (`:1024`); `migrated` and `completed` are not on the line but in two prose sentences (`CommandCaMigratePool.cpp:66-68`); progress lines go to stdout, while `cas-fsck` progress goes to stderr (`CommandFsck.cpp:96`).
Proposals: `floor_read` -> `min_reader_generation`; `floor_raised` -> `is_min_reader_generation_raised`; `condemned_rows` -> `blobs_condemned`; `intents_confirmed` -> `blobs_scheduled_for_deletion` (the log's name for the same step); `markers_read`/`bodies_listed` -> `legacy_markers_read`/`blobs_listed`; `slots_read`/`slots_reread` keep; `control_objects_written` keep; add `is_migrated`, `is_completed` as fields.

### O10 `cas-inspect`
Wire-format decode; field names are wire vocabulary (`pid`, `blob_size`, `published_at_ms`, `object`). Recommendation: out of scope, state so in the rules. Unverified: the complete field list per object kind.

## 3. `fsck` in depth

Order of work in `runFsckImpl`: (1) walk every ref log by exact key, fill `reachable_blobs`, `total_blob_refs`, `referenced_logical_bytes` (`CasFsck.cpp:1262-1295`); (2) `report.distinct_blobs` (`:1422`); (3) LIST `blobs/` (`:1437-1449`); (4) HEAD-check reachable blobs (`:1456-1497`); (5) read GC snapshot and classify unreferenced bodies (`:1600-1740`); (6) classify intents (`classifyIntents`, `:560-666`); (7) catalog cut and namespace janitor classes (`:1150`, `:1341`). The counters come from different instants: refs first, listing later. Under writes `referenced_logical_bytes` and `physical_bytes` are not one snapshot.

Field populations:
- `reachable` counts distinct blobs, not manifests or refs. `dangling` counts missing blobs and bad manifest bodies together. `distinct_blobs` is `reachable_blobs.size()` before the existence check, so `distinct_blobs >= reachable + dangling` (stale-walk artifacts at `:1481` are in none).
- `unreachable` is a sum with overlaps: every unreferenced blob (`:1619`) plus manifest debris (`:1965`). `pending_intent_absent`, `pending_token_rejected` and `standing_present` count blobs already inside `unreachable` (switch at `:1731-1736`); `stale_edge` blobs are inside `unreachable` but not `awaiting_gc` (`:1706`). So `unreachable != pending_gc + awaiting_gc + unaccounted`.
- `physical_bytes` adds: listed blob bodies (`:1448`), HEAD-found bodies (`:1467`), every intent object (`:581,607,662`). Not added: manifests, ref logs, legacy markers. In `--namespace` mode it is the HEAD sizes of the scoped reachable blobs only (`:1941`), no intents. The name says "physical" but it is one prefix family.
- Partial scan (`--partial`, `CasFsck.cpp:1999-2006`): every counter is a lower bound of the part walked; `clean()` is false. The SQL path passes no deadline and no `partial_on_deadline` (`ContentAddressedMetadataStorage.cpp:1194`), so SQL rows are never partial and carry no `partial` field.
- SQL vs CLI differences: SQL runs `detail=false`, `verify_intents=false`, `read_creator_slots=false`, no namespace scope (same line). So SQL `stale_edge` is always 0, `intent_current` and siblings do not exist, `creating_rows` is empty.

Redundant or derivable: `dedup_ratio` (two other fields), `stale_edge_superseded` (diagnostic of a race, no operator action), `intents_verified` (a flag about the invocation, not the pool), `legacy_markers_deleted/_changed` (fix-run counts, not scan results), the `partial` pair when the command also exits 1.

Missing facts an operator asks:
- Deduplicated bytes: confirmed missing. The HEAD loop has the stored size of every reachable blob in hand (`size` at `CasFsck.cpp:1459`, copied to `o.size` at `:1486`), and sums it nowhere: the only byte sums are `physical_bytes` (`:1449,1467,1941`) and `referenced_logical_bytes` (`:1292`). `physical_bytes` includes unreferenced bodies and intents, so it cannot stand in. A one-line addition at `:1496` (`report.reachable_stored_bytes += size`) gives it; payload bytes of distinct blobs would need the manifest `blob_size` kept per distinct blob in the walk at `:1291`.
- Payload vs stored: the logs split `payload_bytes` / `stored_bytes` (`ContentAddressedLog.cpp:108-109`); fsck has `logical` (payload per reference) and `physical` (stored, wider population).
- A verdict: no `status`, no `is_clean`. `FsckReport::clean()` (`CasFsck.h:336`) is called only by gtests (88 call sites), no product surface. Consumers rebuild it from the eight `kFsckHardFindings` columns (`test_cas_cross_table_copy_gc/test.py:65` has a private copy).
- Scan duration, scan start time, namespaces walked (only `ref_records_walked` is there).

Exit status (`cas-fsck`): hard findings throw `BAD_ARGUMENTS` in fixed order and only the first one is reported in the error (`CommandFsck.cpp:231-278`): dangling, chain_broken, corrupted_runs, lifeless_keys, intent_malformed, intent_unread, pending_without_intent. `stale_edge` is the declared exception (summary note only; compensating gate in ca-soak). A partial scan exits 1 with `TIMEOUT_EXCEEDED` unless a finding already threw (`:285`). `BAD_ARGUMENTS` for a data finding mislabels the code. `unchecked` never fails the run. `SYSTEM CAS FSCK` never throws on a finding: the row is the only signal.

## 4. Rules proposal

1. First columns of every result row: `disk_name`, then `status` (`Ok`, `Skipped`, `Conflict`, `Deferred`, `Failed`), then `reason_code` (PascalCase `Enum8`, `None` when nothing to add). Free words like `outcome`, `performed`, `member_retired` as a verdict are replaced by these two.
2. A refusal or a failed run returns a row with `status=Failed` and `error_code`; it does not throw (the caller can still read counts). Exception: argument and access errors throw.
3. A partial result: `is_partial = 1`, and every counter is a lower bound; `status` is not `Ok`.
4. One name per fact across rows, logs and tools; the log's name wins. Counters are noun-first: `blobs_*`, `manifests_*`, `namespaces_*`, `refs_*`.
5. Bytes end `_bytes` and say payload or stored (`payload_bytes`, `stored_bytes`); durations end `_microseconds` or `_milliseconds`; flags start `is_`; round ids are `round_number`, `round_attempt_id`.
6. Gauges and deltas do not share a prefix; a gauge says what it measures at the end of the run.
7. Type: UInt64 counts, UInt8 flags, `Nullable` when not measured (never 0 for "not run"); no joined text lists (`Array(String)` or a count).
8. One row per disk. A listing is a second statement or `DETAIL` form that returns rows with the same columns, not text lines.
9. CLI tools print the same field names, generated from the same field table as the SQL columns (as `kFsckFields` does for fsck), so the two surfaces cannot drift.
10. No internal vocabulary (`entries`, `floor`, `M1..M9`, `clamped`, `graduated`) in a column name.

## 5. Regression suite

Clone present: `/home/mfilimonov/workspace/ClickHouse/master/tmp/gc-bastille/research/observability/regression/repo` (HEAD `7ddcb41`). CAS tree: `cas/` with two parallel harnesses, `cas/soak/` (scenario cards) and `cas/soak_tests/` (testflows port), plus `cas/tests/` and `cas/requirements/`. Not edited. Audit reports under `cas/docs/cas-audit-*` mention names but are prose, excluded.

(b) Removed `ProfileEvents`: set = 163 names (`CAS*` present at `39af98edcf4a`, absent at `31dacca3263c`; 23 added). Code files referencing at least one: 41; 869 name occurrences over 140 distinct names. Top: `CASBlobPut` 147, `CASRootGet` 104, `CASBlobBodyPutAvoided` 51, `CASBlobPutDeduplicated` 47, `CASRootList` 36. Heaviest files: `tests/steps/metrics.py` 148 (the registry `CAS_PROFILE_EVENTS`, checked against the binary by `cas_metric_registry_matches_binary` in `tests/metrics.py`), `tests/metrics.py` 55, `soak/scenarios/cards/s19_s22_clone_fetch.py` 45, `s03_s05_scale.py` 41, `s23_s27_misc.py` 28, `s34_s35_d1_churn.py` 33, `soak_tests/cards/s23_s27.py` 34.

(c) Old log columns: files that query `cas_gc_log`, `cas_log`, `cas_mounts` and use an old column: `requirements/requirements.py` 48 lines, `soak/scenarios/framework/observe.py` 26, `soak_tests/steps/observe.py` 12, `soak/soak/signals.py` 9 (`round_id`, `phase_duration_microseconds`, `event_type='Phase'`), `s43_same_uuid_recreation.py` 7, `soak_tests/cards/s39.py` 4, `t8_s45_drain_observation.py` 3, 4 more files with 1-2 each. `cas_mounts` old columns: none found in code (grep for `lifecycle*`, `expires_at`, `gc_fenced`, `wedged_namespace_count`).

(a) Command outputs: GC RUN columns in one place, `tests/steps/gc.py:12` `GC_RUN_COLUMNS` (18 names, includes `candidates_marked`, `entries_graduated`, `entries_redeleted`, `fence_outs`); readers of the parsed row use it. A few cards read GC fields directly: `s03_s05_scale.py:394-397` (`objects_replaced`, `objects_spared`), `s12_s14_faults.py:301` (`outcome`), `t8_s45_drain_observation.py:25-27`. Fsck is parsed in three places: `soak/soak/fsck.py:92`, `soak_tests/oracle/fsck.py`, `tests/steps` (via `cas-fsck`); about 28 + 16 + 26 mentions of summary keys across `soak/`, `soak_tests/`, `requirements.py`. Drop-member fields: `s45_decommission_hidden_removing.py` 22, `soak_tests/cards/s45.py` 10. Rebuild and dry-run keys: 9 and 6 in `soak/scenarios/cards/s28_s33_corner.py`, `soak_tests/cards/s28_s33.py`.

Mapping per server version: there is none. Two registries exist (`CAS_PROFILE_EVENTS`, `GC_RUN_COLUMNS`) and they are exact-match checks against one binary, not per-version maps. Log, metric and fsck names are scattered across `soak/` and the duplicated `soak_tests/`. A rename step needs one new module (old name -> new name, per version) before the sweep.

## 6. Size estimate

| Area | Files | Notes |
|---|---|---|
| Product | about 12 | `ISQ` (4 builders), `CasFsck.h/.cpp` (field table, report fields optional), `CommandFsck.cpp`, `CommandCaDropMember.cpp`, `CommandCaGcRebuild.cpp`, `CommandCaGcDryRun.cpp`, `CasGc.cpp` (`writeTo`, `clamped_shards`, counter keys), `CasMigratePool.cpp`, `CasDecommission.cpp` (counter keys), `RoundReport` if `round_attempt_id` is added |
| gtests | 8-12 | `gtest_cas_fsck.cpp`, `gtest_cas_fsck_findings.cpp`, `gtest_cas_gc_rebuild.cpp`, `gtest_cas_decommission*.cpp`, `gtest_cas_migrate_pool.cpp`, `gtest_cas_gc_round.cpp`; fewer if struct field names stay and only the surface names change |
| Stateless | 9 tests + 2 references | `04290 04295 05020 05023 05024 05217 05388 05486 05815`, `05020.reference`, `05815.reference` |
| Integration | 5-8 | the five FSCK readers, `test_cas_cross_table_copy_gc`, `test_cas_drop_pool_member`, `test_cas_request_window` |
| Docs | 6-8 | `system.mdx`, `debugging.md`, `migration.md`, `mounts-and-leases.md`, `troubleshooting.md`, `garbage-collection.md`; no `docs/en/operations/system-tables` page for these commands |
| Tooling (master `utils/ca-soak`) | about 15 | `soak/fsck.py`, `intents.py`, `convergence.py`, `run.py`, scenario cards `s28`, `s45`, `s47`, framework `gc.py`, `lifecycle` dry-run parser |
| Regression | about 25 | `gc.py` registry, 3 fsck parsers, `s45`/`s28` cards in both trees, plus the PE and log sweep (41 + 11 files) |

Order: (1) GC RUN and DROP POOL MEMBER rows, the smallest and most-read, with their log twins already named; (2) GC REBUILD and the `clamped_shards` drop; (3) FSCK field table and a `status` column, then the bytes columns; (4) CLI tools generated from the same tables; (5) dry-run and migrate; (6) regression name map and tooling in the same wave as each step, never later.

## 7. Open points for the owner

1. Break or alias the old names. GC RUN is read by 9 stateless tests, 3+ soak drivers and the regression registry. Recommendation: break at once in one commit series with the version map in the regression suite, as the log step did; no alias columns (the compat triple `entries_graduated` etc. is the pattern to remove).
2. Does a dirty pool return a row or throw? Today `SYSTEM CAS FSCK` returns a row and never throws; the CLI throws `BAD_ARGUMENTS`. Recommendation: SQL returns `status` plus the first `reason_code`; CLI exits nonzero from the same value, with a code that is not `BAD_ARGUMENTS`.
3. fsck bytes: split `physical_bytes` and add `reachable_stored_bytes`. Recommendation: do it; it is the question operators ask about dedup, and it costs one sum at `CasFsck.cpp:1496`. Exact deduplicated payload bytes need a per-distinct-blob size in the walk: separate, small.
4. Drop `clamped_shards` and the log counter `namespaces_held` of `GCStateRebuild` (always 0, never incremented). Recommendation: drop both.
5. Row-per-finding `DETAIL` form of `SYSTEM CAS FSCK` and of the dry-run. Recommendation: later; this step only aligns names and the verdict.

Could not verify: per-file column readers in integration tests beyond the cross-table one; whether `pending_retired` and `blobs_pending_delete` are the same quantity (one reads the published `gc/state`, the other the proposed seal); `ToolDeadline` default behaviour for the SQL fsck; the exact `ON CLUSTER` result shape; the full `cas-inspect` field list; which server version the regression clone's head targets.
