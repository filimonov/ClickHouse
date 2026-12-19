# CAS documentation: independent review

Scope: the 26 pages under `docs/en/antalya/cas/`, the five `cas_*` system table pages and `utils/cas-monitoring/README.md`, as in `snapshot/`. Old state for comparison: the 26.6 release docs (`v26.6.8.20004-1.altinityantalya`), exported to `expert/v266/`.

Method: I read `index.md`, `quick-start.md`, `configuration.md`, `architecture/part-lifecycle.md` and `operations/backup.md` in full. Six readers read the other pages in full against one checklist (`expert/CHECKLIST.md`); their notes are `expert/notes-g1..g6-*.md`. I spot-checked at least one finding per page against the page (listed in the appendix B). Word counts are `wc -w`. Section word counts were measured with `sed -n a,bp | wc -w`. "(inferred)" marks a judgement I did not check against a page.

## 1. Verdict

1. The set is far from the yardstick. It has grown from 51 k words in 26.6 to 137 k (CAS pages 48 k -> 117 k, system tables 3 k -> 15 k, plus a 6 k README). Most of the growth is in operator pages: `debugging.md` x5.5, `monitoring.md` x7.5, `configuration.md` x4.1, `migration.md` x3.8, `troubleshooting.md` x3.4.
2. The beginner path is good and short: `index.md`, `quick-start.md`, the term box of `health.md`. After that the reader falls into developer text.
3. About 270 passages narrate history, tests or code instead of current behaviour (section 3). About 60 of them describe states that no user ever ran (renames and formats inside 26.8 development).
4. Roughly 40 % of the words are design record: proofs, protocol step numbers, function and file names, request-count tables, retry algorithms.
5. Reference material exists but is spread over prose: settings explained in 3 to 5 places each, metrics in 8 tables on 3 pages, `SYSTEM CAS` statements with no syntax page.
6. Biggest problem 1: **operator pages carry design and development history.** `migration.md`, `configuration.md`, `debugging.md`, `troubleshooting.md` and `monitoring.md` hold renamed counters, intermediate formats, test-stand anecdotes, PR links and algorithm descriptions.
7. Biggest problem 2: **no layer between "quick start" and "protocol specification".** There is no one-page "how it works", no glossary, and core words (`generation`, `tombstone`, `CAS`, `envelope`, `incarnation`) have two to four meanings each.
8. Biggest problem 3: **the same thing is told in many places, differently.** Health checks (3 pages), alert rules (2), lease arithmetic (5), the 26.6 upgrade (5), FSCK classes (3), GCS test status (3).
9. A user-facing set of about 50 k words plus 18 k words of marked internals would cover more than today (section 8).
10. Most value for least risk: delete the development history and fix the broken links first (steps 1-3 of section 9, about -12 k words, no new text needed).

## 2. Map of what exists

Grades: G good, P partial, B poor. Columns: current = states current behaviour only; begin = a beginner can follow; detail = right level of detail; dup = free of duplication (B = heavy duplication).

| Page | Purpose | Main audience | Words (26.6) | Kind | current | begin | detail | dup |
|---|---|---|---|---|---|---|---|---|
| `index.md` | What CAS is, fit, status, page map | beginner, evaluator | 1733 (782) | concept | P | G | P | P |
| `quick-start.md` | Local disk, first table, S3 variant | beginner | 1329 (665) | task | P | G | P | G |
| `bucket-requirements.md` | Store contract, must-not list, rights, rate limits, providers | operator | 4603 (1731) | reference + design + test log | P | B | B | P |
| `bucket-layout.md` | Prefixes in the bucket, who writes and deletes | operator | 1693 (new) | reference | P | G | P | P |
| `tuning.md` | The settings that need a decision | operator | 1641 (new) | task + reference | G | P | P | B |
| `configuration.md` | Every setting | operator | 9975 (2417) | reference + algorithms + upgrade notes | B | B | B | B |
| `roadmap.md` | Shipped, planned, rejected | evaluator | 1145 (1050) | status + design stance | B | P | P | B |
| `operations/health.md` | Five checks, four bad states | operator, on-call | 4893 (new) | task + troubleshooting | G | P | P | B |
| `operations/monitoring.md` | Tables, queries, metrics, pool statistics, alerts | operator | 11217 (1499) | eight kinds mixed | G | B | B | B |
| `operations/troubleshooting.md` | Symptom table, deep dives, commit errors, stopping work | on-call | 10388 (3030) | troubleshooting + design | P | B | B | B |
| `operations/debugging.md` | SQL investigation, `SYSTEM CAS`, offline tools, output columns | on-call, support | 12798 (2343) | five kinds mixed | P | B | B | B |
| `operations/backup.md` | `BACKUP`/`RESTORE` on CAS | operator | 1517 (1290) | concept + reference | G | P | P | P |
| `operations/migration.md` | Move data, 26.6 upgrade, remove a member, recreate id | operator | 9142 (2432) | four jobs mixed | B | B | B | P |
| `architecture/index.md` | Concept, Git analogy, invariants, positioning | beginner, developer | 1113 (1078) | concept + design record | P | P | P | P |
| `architecture/storage-layout.md` | Key shapes, envelope, codecs, example tree | operator, developer | 1485 (1179) | reference | P | P | P | B |
| `architecture/blob-protocol.md` | Publish/reuse, deletion intent, writer-vs-GC race | developer | 3304 (2180) | design record | G | B | B | P |
| `architecture/mounts-and-leases.md` | Identity, lease, epochs, decommission | developer | 4895 (4393) | design record | P | B | B | P |
| `architecture/manifests-and-refs.md` | Manifests, ref ledger, recovery, orphan sweep | developer | 3802 (2594) | design record | P | B | B | P |
| `architecture/part-lifecycle.md` | Publish protocol, crash table, operation mapping | operator, developer | 2040 (1826) | concept + reference | G | P | P | P |
| `architecture/replication.md` | Fetch by relink | developer | 1909 (1637) | design record | P | B | P | P |
| `architecture/garbage-collection.md` | GC round specification | developer | 18014 (10593) | design record + reference + ops | P | B | B | B |
| `architecture/read-path.md` | Read resolution, caches | operator, developer | 1005 (943) | concept | G | P | G | P |
| `architecture/namespaces.md` | Namespace, `life_id`, catalog | developer | 2509 (1687) | design record | P | P | B | P |
| `architecture/backend.md` | Backend interface, dialects, probe | developer | 1708 (1550) | design + reference | G | B | B | P |
| `architecture/correctness.md` | TLA+ models and test volume | developer, reviewer | 1651 (1309) | design record | B | B | B | P |
| `architecture/design-history.md` | Rejected designs, dated turns | developer | 1231 (1193) | changelog | B | B | B | P |
| `system-tables/cas_log.md` | `system.cas_log` | on-call | 5875 (438) | reference | G | P | B | P |
| `system-tables/cas_gc_log.md` | `system.cas_gc_log` | on-call | 4770 (1787) | reference | G | B | P | P |
| `system-tables/cas_gc.md` | `system.cas_gc` | operator | 2036 (new) | reference | G | P | P | P |
| `system-tables/cas_disks.md` | `system.cas_disks` | on-call | 1073 (new) | reference | G | P | G | P |
| `system-tables/cas_pool_members.md` | `system.cas_pool_members` | on-call | 983 (new) | reference | G | P | G | P |
| `utils/cas-monitoring/README.md` | Dashboards and alert rules kit | operator | 5886 (new) | task + reference + test record | G | P | B | B |

Pattern: concept pages grew little since 26.6; operator pages grew 3 to 7 times. The growth went where readers least need depth.

## 3. Changelog and history leakage

### 3.1 Counts per page

"History" = narrates a change, an old name, a test run, a PR, a removed object. "Internals" = code names, fix notes and design rationale told as if it were behaviour (counted only where readers listed them). Full rows (line, quote, kind, verdict) for every page are in appendix A.

| Page | History passages | Of them: states no user ran (intra-26.8) | Main kinds |
|---|---|---|---|
| `operations/migration.md` | 44 | 17 | rename tables, reader generation 3, PR link, wrong release label |
| `architecture/design-history.md` | 31 | whole page | dated turns, rejected designs |
| `configuration.md` | 24 | 6 | upgrade sections, PR link, test-stand provenance, "before release" |
| `operations/debugging.md` | 19 | 2 | generation 4, legacy markers, "do not occur" enum lists |
| `architecture/garbage-collection.md` | 16 | 3 | swapped phase anchors, removed design, old setting name |
| `operations/troubleshooting.md` | 16 | 0 | migration refusals, test-stand timing, code names |
| `architecture/mounts-and-leases.md` | 15 (5 history, 10 internals) | 0 | 26.6.4 notes, "Page 4 of 4", fix notes |
| `architecture/manifests-and-refs.md` | 11 | 3 | K0/K1 cut narration, generations |
| `architecture/correctness.md` | 11 | n/a | superseded models, soak incidents, "built test-first" |
| `bucket-requirements.md` | 11 | 3 | dated GCS test status, generation 3 |
| `roadmap.md` | 10 + "Shipped" section | 1 | "earlier build", CI credentials |
| `architecture/namespaces.md` | 9 | 4 | failure-window fix narration |
| `architecture/blob-protocol.md` | 8 (1 history, 7 internals) | 0 | fix notes, reviewer voice |
| `operations/monitoring.md` | 8 | 2 | "Replaces `CASGCPendingReclaim`", test anecdotes |
| `architecture/replication.md` | 6 | 0 | "tried and rejected", rolling-upgrade sender |
| `architecture/backend.md` | 5 | 0 | fix rationale, invariant tag |
| `bucket-layout.md` | 5 | 1 | "Temporary files of older builds" |
| `architecture/storage-layout.md` | 4 | 1 | generation 3 `_ckpt`, "future janitor" |
| `utils/cas-monitoring/README.md` | 3 | 1 | test provenance |
| `quick-start.md` | 2 | 0 | unprefixed keys, `cas-migrate-pool` |
| `architecture/part-lifecycle.md` | 2 | 0 | self-praise, code rationale |
| `operations/backup.md` | 2 | 0 | unshipped backup model at the top |
| `index.md` | 1 | 0 | GCS test status |
| `architecture/index.md`, `tuning.md`, `operations/health.md`, `cas_log.md`, `cas_gc_log.md`, `cas_disks.md`, `cas_pool_members.md` | 1 each | 0 | |
| `architecture/read-path.md`, `cas_gc.md` | 0 | 0 | |
| **Total** | **about 270** | **about 45-60** | |

Correction to the reader notes: `notes-g5` calls the unprefixed setting names "intra-26.8 churn". The 26.6 `configuration.md:191` already had "Migration from unprefixed keys", so a 26.6 user can have them. Verdict: keep two lines in the upgrade page. `cas_gc_read_concurrency` is named in the 26.6 docs only as already rejected: no release accepted it; delete.

### 3.2 The worst examples

| Where | Quote | Verdict |
|---|---|---|
| `configuration.md:542-544` | "A build without the declared-lease rule (before `v26.6.8.20003`; in the 26.8 line, before the merge of https://github.com/Altinity/ClickHouse/pull/2805)" | Delete the 26.8-line/PR clause; keep "26.6 builds before `v26.6.8.20003`" on the upgrade page. Same text at `migration.md:168-170`. |
| `migration.md:513` | "In 26.8, `system.cas_mounts` held both the mount slots of the pool and this server's state of each disk." | Wrong label: `cas_mounts` is the 26.6 table. Relabel "26.6"; cut the table to a column mapping. Same mislabel at `migration.md:548`, `553`, `576`. |
| `migration.md:185-227` (568 words) | "A pool at reader generation 3 or higher uses the one-request ref append." | Delete. Generation 3 is a development step; 26.6 is generation 1, 26.8 is 4. |
| `migration.md:376` | "`CASGCPendingReclaim_<disk>` asynchronous metric \| Removed. It was condemned minus deleted blobs of this process since it started, so it reset at a restart and was wrong" | Delete: the metric is not in 26.6. Same name at `monitoring.md:393` ("Replaces `CASGCPendingReclaim`"). |
| `index.md:52`, `roadmap.md:48-51`, `bucket-requirements.md:251-260` | "the regular `gcs_hmac` live tests passed on an earlier build ... CI does not supply the credentials required by `test_gcs_live`, so its live cases are skipped" | Replace in all three by one line in one place: "GCS: implemented; `gcp_oauth` not yet verified against real GCS." |
| `configuration.md:207-216` | "30 s and 120 s measured; 40 s derived from the threshold below" / "The measured cells come from one test-stand run per lease" | Delete the Source column and the paragraph; keep the numbers. |
| `configuration.md:101-102` | "any setting below may change semantics, change its default, or disappear entirely before release. Treat this table as a snapshot of the current build" | Delete; it contradicts the compatibility position in `index.md:104-108`. The experimental status is stated in `index.md:102`. |
| `configuration.md:568` | "No test covers this case." | Delete. |
| `configuration.md:476-481` | "During a rolling upgrade within pool generation 4, set `cas_orphan_manifest_sweep_interval_sec` explicitly only after all servers ... support it." | Delete: the only generation-4 builds older than the release are development builds. |
| `troubleshooting.md:374-375` | "On a test stand the upload stopped within seconds. That is a measured time, not a bound." | Delete. |
| `monitoring.md:287` | "in a recorded burst of 20,000-row inserts, one renewal per server took 14 to 20 s because of a store 503" | Restate as a rule: "one slow renewal settled by a retry is normal under store load". |
| `garbage-collection.md:818`, `847`, `881` | "## Phase 16 — orphan sweep {#phase-18-orphan-sweep}" | Renumbering residue: 26.6 numbered the orphan sweep 18; 26.8 renumbered the phases and kept the old anchors, so three section anchors and three cost anchors (`1394`, `1399`, `1414`) name the wrong phase. Use name-only anchors (`#orphan-sweep`). |
| `design-history.md:46` | "\| 2026-07-17 \| An acknowledged `INSERT` that could be lost is traced to a removed durability guard and fixed \|" | Delete the page (3.4). |
| `correctness.md:75` | "The implementation was built test-first (TDD), and the coverage is correspondingly dense" | Delete. |
| `mounts-and-leases.md:10` | "Page 4 of 4 in the CAS architecture set." | Delete (the set has 13 pages; the line was already in 26.6). |
| `manifests-and-refs.md:100` | "The page reads an initial catalog cut `K0`. The mount floor applies to every candidate" (three paragraphs, 100-116) | One sentence: "a candidate is skipped when its namespace row changes during the page". |
| `blob-protocol.md:181` | "This is the interleaving that gets the most reviewer attention" | Delete; reviewer voice. |
| `bucket-layout.md:63-77` | "### Temporary files of older builds" | If 26.6 wrote these files, move a 3-line cleanup step to the upgrade page; else delete (not verified which). |
| `debugging.md:742` | "`Failed` and `Cancelled` do not occur: a failed or stopped round raises instead. `Queued` is the answer of `SYSTEM CAS GC REBUILD` and does not occur here." | Delete "does not occur" lists (also `782`, `866`, `886`). |
| `quick-start.md:56` | "The code enforces the 255-byte maximum without stating a reason." | Delete. |

### 3.3 Rule for the rework

- Delete: anything about development builds, PRs, tests, measurements' provenance, removed names that 26.6 did not have, "do not occur" enum lists, phase renumbering.
- Restate as current behaviour: "now", "no longer", "replaces", "new", "this build", "today", "current implementation".
- Move to the upgrade page as one table: 26.6 name -> 26.8 name, for the names a 26.6 dashboard or script can use (`system.cas_mounts` columns, `cas_gc_log` columns and statuses, `cas_log` columns, retired settings, default changes: lease 30 s -> 40 s, `cas_gc_io_concurrency` 16 -> 48, four budgets 5000 -> 0, `clickhouse-disks cas-gc-rebuild` -> `SYSTEM CAS GC REBUILD`).
- Keep in place, one line each: forward-compatibility rules a monitor needs ("new enum values may appear", `cas_disks.md:71`, `cas_pool_members.md:66`), and `cas_gc_log.md:21` (the old table is renamed to `cas_gc_log_N`).

### 3.4 What `roadmap.md` and `architecture/design-history.md` should become

- `architecture/design-history.md`: remove from the published docs. It is a dated development log ("Turns at a glance", 17 rows from 2026-07 on) plus rejected designs. Keep two facts elsewhere: "why not extend zero-copy" (2-3 lines in `index.md`), "26.8 replaced marker-based deletion with deletion intents" (one line in the upgrade page). If the archive is wanted, move it to `docs/superpowers/` or an ADR directory in the source tree.
- `roadmap.md`: rename to "Status and limits", about 400 words. Keep: status (3 lines), "not available yet" (GCS `gcp_oauth` verification, Azure, native backup model, WORM, encrypted disk over CAS, first-class local pools: one line and one link each), known limits as one table. Delete: "Shipped" (`roadmap.md:16-60`, restates `index.md` and architecture pages), "Deliberately rejected directions" (`110-123`), the git-metaphor backup design (`96-108`), "approved but not implemented" (`102`). Merge into `index.md#status` if the owner does not want a visible roadmap.

## 4. Level of detail

### 4.1 Ten sections that explain small things at length

| # | Section | Words | What it spends words on | What the reader needs instead |
|---|---|---|---|---|
| 1 | `operations/monitoring.md:351-609` "Pool statistics" | 3460 | Unknown-sums cause table, rebuild effects, ownership-change table, an upgrade subsection | What each figure means, when it is `NULL`, the one fix (`SYSTEM CAS GC REBUILD FORCE`). About 600 words. |
| 2 | `operations/debugging.md:718-902` "Command output" | 3203 | A 44-row FSCK column table that repeats the intent classes; `cas-migrate-pool` output | The 10 columns an operator reads, on the statements reference page; the rest in `--help`. |
| 3 | `utils/cas-monitoring/README.md:155-188` "Panel notes" | 2337 | Tooltip text, 14 of 34 entries twice (Prometheus and SQL variants), one tail sentence 9 times | One table: panel, source, what "bad" looks like. |
| 4 | `system-tables/cas_log.md:284-393` "Sentences" (+ "Reasons" `156-217`, 672) | 2249 | One sentence per (`event_type`, `status`, `reason`), restating three other tables | One table `event_type | status | reason | meaning`. |
| 5 | `operations/migration.md:353-391` + `453-577` | 1996 | Rename tables, many names never released, "Now ..." in about 35 cells | One 26.6 -> 26.8 name table of about 25 rows. |
| 6 | `operations/debugging.md:528-655` "`SYSTEM CAS GC REBUILD`" | 1990 | 25 bullets on what is counted where, what the rebuild does not do, which `gc/state` formats are refused | When to run it, where, its effect, how to read the result, the error table. About 400 words. |
| 7 | `operations/troubleshooting.md:333-428` "Stopping CAS work" | 1963 | Cancellation semantics per request class, S3 client error substitution, test-stand timing | What `KILL QUERY` does to an `INSERT`, a merge, `FSCK`, `GC RUN`; what can be left behind; "check before you rerun". About 250 words. |
| 8 | `system-tables/cas_gc_log.md:151-238` phase metrics | 1901 | 88 keys, about 40 of them read-ahead and `HEAD` pipeline counters | Totals, failures, delete-wave figures, the keys alert rules use. |
| 9 | `architecture/garbage-collection.md:1249-1420` "Per-phase backend cost" | 1491 | Lower-bound request counts per phase | The summary table at `1185-1200` only. |
| 10 | `configuration.md:352-436` "Blob-delete request size" | 1462 | The trial-round controller: sizes, verdicts, ceilings, holds of 256 to 4096 requests | "Deletes are batched; the size adapts; lower `cas_gc_blob_delete_max_keys_in_flight` when the store answers `SlowDown`." |

Next in line: `garbage-collection.md:361-461` (1388 words on the fold's stop and read-ahead), `mounts-and-leases.md:120-216` (1371 words of renewal mechanics), `correctness.md:25-43` (904-word model table). Single table cells: `troubleshooting.md:24` 441 words, `configuration.md:125` (`cas_request_window_ms`) 421 words, `configuration.md:123` (`cas_gc_io_concurrency`) 306 words.

The lease arithmetic (24 s / 31 s / 38 s cutoffs, `L + L / 20 + P / 2`) is explained in five places: `configuration.md:114`, `130-154`, `200-221`; `tuning.md:86-102`; `mounts-and-leases.md:174-216`; `monitoring.md:106-141`; `health.md:296-327`. One table on one page is enough.

### 4.2 Too thin for something a user must know

| Topic | What is missing | Where it should go |
|---|---|---|
| Upgrade from 26.6 | No single ordered runbook. `migration.md` never says "install the 26.8 binary" between "stop every server" (`241`) and "run the tool"; no post-upgrade verification; no "take a bucket copy first" although `migration.md:324` says "None of these can be undone". `migration.md:178` "Upgrade the servers one at a time" contradicts `migration.md:241` "Stop every server and every tool of the pool". | Upgrade page |
| When space comes back | Never in wall-clock time. The reader gets "round n, n+1, n+2" (`garbage-collection.md`) and "some time after `DROP`" (`index.md:40`). | How it works; capacity page |
| Capacity and cost | No page. Requests per insert, per GC round and per lease renewal, expected bucket size versus data size, objects per part, `LIST` costs: scattered or absent. | New capacity and cost page |
| `SYSTEM CAS` statements | `configuration.md:640-645` is a bare list. Syntax, privileges (`health.md:347`), output columns (`debugging.md:718-902`) and effects (`debugging.md` sections) live on three pages. | New statements reference |
| Offline tools | `cas-fsck`, `cas-inspect`, `cas-gc-dryrun`, `cas-migrate-pool`, `cas-drop-member` have no reference page; flags sit in table cells of `debugging.md:685-690` (one cell about 330 words). | New tools reference |
| Error messages | Users search by message text. Messages are spread over a 47-row unsorted symptom table (`troubleshooting.md:17-63`), refusal tables in `migration.md` and `mounts-and-leases.md:105-116`, and the crash table in `part-lifecycle.md`. | Error index |
| Bucket setup | No checklist before creating the bucket (versioning off, soft delete off, no lifecycle except abort-multipart, no Object Lock), no IAM policy example: `bucket-requirements.md:180` "Whether a particular IAM policy suffices was not exercised." | Bucket requirements, top |
| Backup operations | No advice on a replicated table (which replica), schedule, verification, size and time; no plain statement that `BACKUP` is the only supported second copy of the data. | Backup page |
| Glossary | None. | New page |
| Daily routine | `health.md` has five checks but no cadence and no "automate these" list; `monitoring.md:17-35` restarts the numbering. | Health page |

## 5. Coverage against the owner's list

| Owner's item | State | Where |
|---|---|---|
| What CAS is and why, five minutes | Present and good | `index.md:10-55`. Cut the GCS test cell (`52`) and the file-format list (`48`). |
| How it works: one concept page | Present but buried | `index.md:22-40` (good, 300 words), `architecture/index.md`, then 12 design pages. No middle layer. |
| How it works: depth | Present, too deep | 13 architecture pages, 47 k words, mostly design record. |
| Setup: prerequisites | Scattered | `quick-start.md:15-18`, `bucket-requirements.md`, `index.md:57-65` |
| Setup: bucket | Present but buried | `bucket-requirements.md`: the contract is below 100 lines of probe internals. |
| Setup: minimal config, first table, verification | Present and good | `quick-start.md` (local), `quick-start.md:167-193` (S3, verification by "repeat steps 3 to 5"). |
| Operate: day-to-day checks | Present, duplicated | `health.md` (five checks), `monitoring.md:17-35` (two more), README dashboards table (`42-46`). |
| Operate: monitoring | Present, scattered | `monitoring.md`, `health.md`, README; metrics in 8 tables with three naming styles (bare `CASMountWritePauses`, `ClickHouseProfileEvents_...`, `chi_clickhouse_event_...`). |
| Operate: backup | Present but thin on operations | `operations/backup.md` |
| Operate: upgrade and migration | Present, mixed with history | `migration.md` (four jobs), `configuration.md:483-599`, `debugging.md:904-921`, `troubleshooting.md:41-52`, `index.md:110` |
| Operate: capacity and cost | Missing | Fragments: `bucket-layout.md:114-133`, `index.md:49`, `bucket-requirements.md:186-247`, `garbage-collection.md:1185-1200` |
| Operate: failure handling | Present, scattered | `troubleshooting.md`, `debugging.md`, `health.md` bad states A-D, `mounts-and-leases.md:105-116` |
| Reference: settings | Present, overloaded | `configuration.md`: no Type column, no reload/restart column, algorithms in cells |
| Reference: system tables | Present and mostly good | five `cas_*` pages; `cas_gc.md:63` puts 20 columns in one 215-word bullet; `cas_log.md` has four overlapping tables |
| Reference: SQL commands | Scattered | `debugging.md`, `health.md:347`, `configuration.md:640`; external `/sql-reference/statements/system` anchors linked only for `GC RUN` and `DROP POOL MEMBER` (not in the snapshot, not checked) |
| Reference: tools | Scattered | `debugging.md#offline-tools`, `migration.md` |
| Reference: metrics and events | Scattered | `monitoring.md:219-252` plus 7 other tables; `/antalya/metrics-and-events` is linked 4 times but is not in the snapshot (not checked) |
| Reference: error codes | Missing as a reference | see 4.2 |
| Reference: limits | Scattered | `roadmap.md` known limitations, `index.md`, `quick-start.md:56,189` (id 255 bytes, prefix 668 bytes), `backup.md:139-162` |

## 6. Structure problems

### 6.1 Duplicated explanations

| Topic | Pages |
|---|---|
| Five health checks and GC leader checks | `health.md:32-163`, `monitoring.md:17-35`, `monitoring.md:611-701`, README `42-46` |
| Alert rule scope and timing (`for`, 15 s scrape, one pool per label) | `monitoring.md:703-746` and README `92-111` (near verbatim, `monitoring.md:742` = README `100`) |
| Lease cutoffs and restart wait | `configuration.md`, `tuning.md`, `mounts-and-leases.md`, `monitoring.md`, `health.md` (see 4.1) |
| 26.6 upgrade | `migration.md`, `configuration.md:483-599`, `debugging.md:904-921`, `troubleshooting.md:41-52`, `index.md:110` |
| Mount renewal reasons | `debugging.md:205-259`, `troubleshooting.md:287-331` |
| FSCK intent classes and data-loss columns | `debugging.md:430-464`, `debugging.md:779-824`, `troubleshooting.md:32-38` |
| FSCK duration and lock | `debugging.md:389-412`, `troubleshooting.md:43`, `troubleshooting.md:342` |
| Remove-member rerun rule | `migration.md:685-707`, `health.md:271-294`, `troubleshooting.md:44-46` |
| Bucket keys | `bucket-layout.md` (operator view), `architecture/storage-layout.md` (developer view), different words for the same keys |
| "Never touch" list | `bucket-layout.md:14-22`, `bucket-requirements.md:136-168` |
| Rights on `blob-intents/` | `bucket-requirements.md#deletion-intents`, `migration.md:275-295` |
| GCS status | `index.md:52`, `roadmap.md:48-51`, `roadmap.md:64-65`, `bucket-requirements.md:251-260` |
| Reads while a part is in flight | `part-lifecycle.md:169-173`, `read-path.md:79-85` (same paragraph) |
| Namespace removal | `namespaces.md:139-224`, `manifests-and-refs.md:389-396` |
| Settings tables | `tuning.md:20-36` repeats 9 rows of `configuration.md`; `garbage-collection.md:1228-1243` repeats the GC pacing table |
| 5 MiB `UploadPartCopy` rule | `backup.md:73`, `83-90`, `149-154` (three times on one page) |
| Log-table startup boilerplate | `cas_log.md:20-36`, `cas_gc_log.md:26-33` and the other system table pages |
| Inside one page | `troubleshooting.md:30` = `241` (`NO_REPLICA_HAS_PART`), `troubleshooting.md:26` = `212-233` (`old_parts_lifetime`), `cas_gc.md:27-32` = `80-86` (`state`) |

### 6.2 Pages that mix kinds

- `configuration.md`: reference, algorithm description (`352-481`), troubleshooting (`167-198`), upgrade notes (`483-599`).
- `debugging.md`: how-to (`18-358`), statement reference (`360-716`), output reference (`718-902`), upgrade note (`904-921`), bug checklist (`923-939`).
- `troubleshooting.md`: symptom table, then commit-protocol and cancellation semantics (`246-428`, about 40 % of the words).
- `monitoring.md`: eight kinds, including PromQL rule design and rebuild internals.
- `migration.md`: four separate jobs; its description and intro name only three of them and not the upgrade, which is 70 % of the page.
- `health.md`: runbook plus setup steps (Prometheus endpoint `369-389`, log tables `391-412`).
- `architecture/garbage-collection.md`: specification, operations (stop requests, log lines), reference (settings, metrics, anomalies) and a cost model in 1480 lines.
- `architecture/mounts-and-leases.md`: protocol design plus an operator procedure (decommission steps `381-410`) and a refusal table.

### 6.3 Navigation

- Order: the sidebar puts "Bucket requirements" (position 6) after "Configuration" (5), but `quick-start.md:18` says to read it first. The `index.md` map has a third order.
- System tables live under `/operations/system-tables/` and are absent from the `index.md` map.
- The map's "Dashboards and alert rules" row has no link (`index.md:123`).
- Counts that disagree: `index.md:119` says "the three common bad states" and `health.md:2` "the three most common bad states"; `health.md` has four (A-D). `monitoring.md:17` heading `{#five-checks}` then lists checks "1." and "2.". `garbage-collection.md:31` says "18 phases"; the table has 19 rows (with `11a`). `debugging.md:12` says "the three system tables"; the page queries five.
- Broken or wrong links: `troubleshooting.md:208` -> `/antalya/cas/tuning#one-object-per-part` (the anchor is `#compact-parts`); six swapped GC phase anchors (3.2); `part-lifecycle.md:69` uses a relative `replication.md` link unlike every other link; `blob-protocol.md:15-16` sends layout readers to the overview page instead of `storage-layout.md`; `storage-layout.md:100-102` table header has 3 columns and 4 separators.
- Circles: `monitoring.md:19` -> `health.md`, `health.md:416` -> `monitoring.md`; `troubleshooting.md:12-15` -> `debugging.md` -> `monitoring.md`; `index.md:110` links two different pages for the one 26.6 migration.
- Contradiction: `storage-layout.md:43` says `gc/maintenance_state` is written by a "future janitor"; `namespaces.md:205` describes the janitor as running.

### 6.4 Terms used before they are defined

No page defines "pool" except the term box of `health.md:16-20`. Used without definition or link: namespace (`debugging.md`, `monitoring.md:31`), fold and fold seal (`debugging.md:161`, `migration.md:303`, `bucket-requirements.md:157`), precommit (`index.md:37`, `architecture/index.md:43`), writer epoch (`manifests-and-refs.md:36-41`, defined late in `mounts-and-leases.md:232`), deletion intent (`architecture/index.md:48`), envelope (`configuration.md:114`, defined inside the cell of row 124), reader generation and token dialect (`configuration.md`, `migration.md`), incarnation (`blob-protocol.md:33`, explained at `282`), observe gate (`part-lifecycle.md:47`, defined nowhere).

### 6.5 Several names for one thing

| Thing | Names found |
|---|---|
| The storage unit | pool, bucket, bucket path, pool prefix, pool path, store, object store |
| A server in a pool | pool member, member, server root, `server_root_id`, `cas_server_root_id`, mount slot, slot, mount, mountpoint object, "layout subtree identity" (`configuration.md:106`) |
| Removing a server | remove, decommission, retire, drop, scale down, `DROP POOL MEMBER`, farewell, terminated |
| A blob on its way out | condemned, retired, scheduled for deletion, candidate / pending / standing, "deletion pipeline", garbage |
| One GC execution | round, fold, pass, attempt, round execution |
| GC's saved state | fold seal, seal, `gc/state`, GC snapshot, snapshot generation, adopted baseline, coverage record |
| The ref log | ref log, `_log`, log record, ref-log txn, transaction, lane, ref lane, append lane |
| File content object | blob, body, object, payload |
| A namespace's life | `life_id`, incarnation, `NamespaceLifePhysicalId`, life |
| Backup protection | pointer holding, pin, hold, keep alive |
| Hash names | `cityhash128` (setting) vs `ch128` (key), `xxh3-128` vs `xxh3` (`storage-layout.md:62` vs `blob-protocol.md:141`), never mapped |
| The disk | `CAS` disk, `content_addressed` disk (`configuration.md:123`), content-addressed disk, CA (`part-lifecycle.md:27` "CA transaction overlay") |
| GC phases | seven phases have two unrelated names: table names (`ReconcileNamespaceCatalog`, `CheckMountLeases`, `PlanFold`, ...) vs section titles (pre-fold ref drain, heartbeat floor, defer decision, ...) |

One word, several meanings:

| Word | Meanings |
|---|---|
| generation | pool format generation (1-4); `_ckpt` format generation; GC snapshot generation (`gc/gen/<n>`); GCS object generation token |
| tombstone | epoch tombstone (`manifests-and-refs.md`); owner tombstone (`mounts-and-leases.md`); deleted object |
| `CAS` | the product; compare-and-swap ("token-`CAS` write", "CAS-engine attempt" `replication.md:77`, "Post-`CAS` hand-off" `configuration.md:345`) |
| envelope | object frame `[header][payload]` (`storage-layout.md:71`); per-attempt time budget (`configuration.md:124`) |
| incarnation | a version of an object at a key; a namespace life |
| fence | in-process fence of a disk; GC's `gc_fenced` of a slot (`mounts-and-leases.md:150-153` vs `189-190`) |

Architecture versus operations: operations pages say "pool member" and "garbage"; architecture says "server root", "mount slot", "condemned", "candidate". Nothing links the two vocabularies.

## 7. Prose quality

Rules: point first; short sentences; common words; active voice; paragraphs of at most four sentences; no private references.

| Fault | Examples |
|---|---|
| Sentences over 35 words | `configuration.md:124` "With background renewal the cadence check requires `cas_mount_renew_period_ms + 2 × envelope + cas_lease_safety_margin_ms < cas_mount_lease_ttl_ms`, which puts an effective ceiling on the frozen connect cap: ..." (about 85 words). `troubleshooting.md:23` "The restarted server waits until its old slot has stayed unchanged for `L + L / 20 + P / 2`, with `L` the longer of its own lease and the old slot's lease and `P` the renewal period: ..." (about 60). `index.md:52` "Google Cloud Storage support is implemented, and its release gate is pending: the regular `gcs_hmac` live tests passed on an earlier build, ..." (about 60). |
| Stacked clauses, noun chains | `configuration.md:125` "`SYSTEM CAS GC STOP` prevents the next attempt of the catalog drain that a scheduled `GC` round runs before its fold, server shutdown that of the namespace removal of an `Atomic` table, ..." `monitoring.md:222` "A ref-append lane could not install a known-durable transaction and now refuses writes, snapshots, and confirmation until durable replay completes". `roadmap.md:72` "token-conditional mutable-object dialect". |
| Hedges without content | `monitoring.md:235` "no healthy number is claimed" (four times on the page). `debugging.md:422` "Not promised." `bucket-requirements.md:180` "Whether a particular IAM policy suffices was not exercised." |
| Code and file names | `part-lifecycle.md:13-14` "driven by `Cas::PartWriteTxn` (`Pool/CasPartWriteTxn.cpp`)". `configuration.md:346` "`GcOutcomes` entry cap". `troubleshooting.md:24` "`isDefinitelyRefusedWrite` definite-failure list". |
| Invariant tags, step ids, PRs | `architecture/index.md:81` "No dangle / no loss / no return". `configuration.md:585` "the point of no return is step M6, which raises the reader floor to 3". `configuration.md:544` "before the merge of https://github.com/Altinity/ClickHouse/pull/2805". |
| Sentences only a product developer can parse | `garbage-collection.md:89` "`suppress_destructive = !anomalies.empty() \|\| !carried_holds.empty() \|\| !frontier_complete \|\| stop_requested \|\| parent_unconfirmed` is computed once and threaded into the merge". `mounts-and-leases.md:245` "The absent-epoch branch of `allocateWriterEpoch` is deliberately paranoid". `namespaces.md:32` "`NamespaceLifeId` deliberately has no default construction ... a compile error, not a runtime aliasing bug." |
| Development voice | `configuration.md:101-102` "may ... disappear entirely before release". `configuration.md:260` "not supported in the current MVP". `roadmap.md:13-14` "since a project this deep in adversarial verification collects real dead ends". |
| Self-praise, reviewer voice | `part-lifecycle.md:114` "This table is the single best summary of the design's crash-safety story". `blob-protocol.md:265` "One asymmetry worth flagging". `architecture/index.md:20-21` "The bet: all you need underneath is a good S3 bucket". |
| Paragraphs over four sentences | `garbage-collection.md` about 38, `monitoring.md` about 30, README about 30, `debugging.md` 19 (`debugging.md:437-450` is one 12-sentence paragraph), `configuration.md` at least 14 (`configuration.md:86`: 9 sentences). |
| Table cells used as essays | `troubleshooting.md:24` 441 words; `configuration.md:125` 421; `configuration.md:123` 306; `cas_gc.md:63` 215 words for 20 columns. |

The good counter-example is in the set itself: `quick-start.md` and `index.md:22-40` use short sentences, tables and expected output. That style should be the norm.

## 8. Proposed target structure

### 8.1 Table of contents

Target sizes are in words. The "Internals" section is for product developers and reviewers; it is marked as such in the sidebar so operators know they can skip it.

| Section | Page | What it holds | Target |
|---|---|---|---|
| Start | Overview | What CAS is, why, when not, status and compatibility position, page map | 1200 |
| Start | Quick start | Local disk, first table, checks with expected output; S3 variant | 1200 |
| Start | How CAS works | One concept page: blobs, manifests, refs, pool, lease, GC, in pictures and plain words; when space comes back in minutes; what each operation costs in requests | 2500 |
| Start | Glossary | Every term once, with a link to its depth page; disambiguates generation, tombstone, envelope, incarnation | 800 |
| Set up | Bucket requirements | Checklist first; supported stores table; rights; what must not run; rate limits | 1800 |
| Set up | Plan a deployment | Pools and prefixes, cold tier, server ids, caches, the few settings to decide (current `tuning.md`) | 1500 |
| Operate | Daily health | One table: check, scope, SQL, metric, alert rule, healthy value, cadence; then bad states | 2000 |
| Operate | Monitoring and alerts | Dashboards kit (install, what to open first), every alert rule with meaning and action | 3000 |
| Operate | Backup and restore | `BACKUP`/`RESTORE`, replicated tables, size and time, verify, `FREEZE` | 1200 |
| Operate | Capacity and cost | Objects per part, bucket size versus data, request rates of inserts, leases and GC, when space returns | 1200 |
| Operate | Upgrade from 26.6 | One ordered runbook: prerequisites, bucket copy, stop, install, migrate, start, verify; points of no return; 26.6 -> 26.8 name table | 2000 |
| Operate | Move data to and from CAS | `MOVE PARTITION`, TTL moves, replicated tables, verification, rollback | 1200 |
| Operate | Add and remove servers | Server ids, remove a member, rejoin, recreate an id | 1800 |
| Operate | Troubleshooting | Symptom index grouped by area (writes, reads, GC, members, store, startup); one-line cells that link to procedures | 4000 |
| Operate | Investigation | SQL recipes over the log tables; what to collect for a bug report | 3000 |
| Reference | Settings | Grouped tables: setting, type, default, range, reload or restart, one-line meaning, link | 4000 |
| Reference | `SYSTEM CAS` statements | Syntax, privileges, effect, output columns, errors, for each statement | 2500 |
| Reference | Offline tools | `clickhouse-disks` commands: flags, output, exit codes | 1500 |
| Reference | System tables | The five `cas_*` pages: column tables, one value table each, two example queries | 7000 |
| Reference | Metrics and events | Every metric and event once: name, type, unit, Prometheus name, meaning | 2500 |
| Reference | Error messages | Message text, code, meaning, link to the fix | 1500 |
| Reference | Bucket layout | Prefix table, who writes and deletes, what never to touch | 1200 |
| Reference | Status and limits | Not available yet; known limits table | 400 |
| Internals | Overview, storage layout, part lifecycle, blob protocol, manifests and refs, mounts and leases, namespaces, replication, read path, backend, garbage collection | Mechanisms and invariants in present tense; no code paths, no history, no proofs | 18000 |
| Repository, not docs | Design history, TLA+ model table, per-phase request counts, retry controller | ADR or `README` next to the code | n/a |

Total published: about 68 k words (about 50 k user-facing plus 18 k internals), against 137 k today.

### 8.2 Where each existing page goes

| Existing page | Words | Destination | Change |
|---|---|---|---|
| `index.md` | 1733 | Overview | Keep; cut about 30 % (GCS cell, file-format list, status paragraph to one place) |
| `quick-start.md` | 1329 | Quick start | Keep; cut about 10 % (prefix byte arithmetic, unprefixed keys note) |
| `architecture/index.md` | 1113 | How CAS works + Internals overview | Split: Git analogy and object model to "How CAS works"; invariants table to Internals |
| `tuning.md` | 1641 | Plan a deployment | Keep; cut lease timeline to 3 numbers; drop rows that repeat settings |
| `bucket-requirements.md` | 4603 | Bucket requirements | Cut about 60 %: probe internals to Internals/backend, GCS rate analysis to capacity page, test log out |
| `bucket-layout.md` | 1693 | Reference: bucket layout | Keep; cut about 25 %; "older builds" section to upgrade page or out |
| `configuration.md` | 9975 | Settings reference | Cut about 60 %: algorithms to Internals/GC, upgrade sections to upgrade page, statement list to statements reference |
| `roadmap.md` | 1145 | Status and limits | Cut about 65 % |
| `operations/health.md` | 4893 | Daily health | Cut about 60 %: setup steps to quick start / monitoring, runbooks to troubleshooting |
| `operations/monitoring.md` | 11217 | Monitoring and alerts + metrics reference | Cut about 70 %: pool statistics internals out, alert design merged with README, metric tables to metrics reference |
| `utils/cas-monitoring/README.md` | 5886 | Kit README (stays in the repository) | Cut about 70 %: install steps and file list; panel and rule notes link to the docs; test provenance to `alert-scenarios/` |
| `operations/troubleshooting.md` | 10388 | Troubleshooting + error messages | Cut about 60 %: commit and cancellation semantics to Internals; migration rows to upgrade page |
| `operations/debugging.md` | 12798 | Investigation + statements reference + tools reference | Split three ways; cut about 50 % overall (output column tables and rebuild internals) |
| `operations/backup.md` | 1517 | Backup and restore | Keep; cut the repeated 5 MiB rule; add operations content (net about +0 %) |
| `operations/migration.md` | 9142 | Upgrade from 26.6 + Move data + Add and remove servers | Split three ways; cut about 60 % (rename churn, M1-M9 internals, refusal essays) |
| `architecture/storage-layout.md` | 1485 | Internals; key table also feeds bucket layout reference | Cut about 30 % (codec table, generation notes) |
| `architecture/part-lifecycle.md` | 2040 | Internals; crash table summary to "How CAS works" | Cut about 30 % (code names, C10 essay) |
| `architecture/read-path.md` | 1005 | Internals | Keep; cut the duplicate in-flight section |
| `architecture/replication.md` | 1909 | Internals | Cut about 35 % (gate cells, history) |
| `architecture/blob-protocol.md` | 3304 | Internals | Cut about 50 % (steps 6-8, race proof to repository, deterministic artifacts) |
| `architecture/manifests-and-refs.md` | 3802 | Internals | Cut about 50 % (file and function names, K0/K1, flowcharts) |
| `architecture/mounts-and-leases.md` | 4895 | Internals; operator parts to Add and remove servers | Cut about 55 % |
| `architecture/namespaces.md` | 2509 | Internals | Cut about 50 % (failure-window narration to troubleshooting) |
| `architecture/backend.md` | 1708 | Internals; supported-store table to bucket requirements | Cut about 50 % |
| `architecture/garbage-collection.md` | 18014 | Internals (about 4000) + settings and metrics references | Cut about 75 %; per-phase cost tables and controller detail to the repository |
| `architecture/correctness.md` | 1651 | Internals, one short "Verification" section (about 300) | Cut about 80 %; model table to the repository with a link |
| `architecture/design-history.md` | 1231 | Repository | Remove from docs |
| `system-tables/cas_log.md` | 5875 | System tables | Cut about 50 %: four tables to one |
| `system-tables/cas_gc_log.md` | 4770 | System tables | Cut about 35 %: read-ahead counters to a collapsed "developer" table or out |
| `system-tables/cas_gc.md` | 2036 | System tables | Keep size; turn line 63 into a 20-row table |
| `system-tables/cas_disks.md`, `cas_pool_members.md` | 2056 | System tables | Keep; split the `WritesPaused` cell |

## 9. Work plan

One pull request per step. Order: most value for least risk first. Sizes are words removed or written.

| # | Pull request | Size | Risk | Value |
|---|---|---|---|---|
| 1 | Mechanical fixes: broken anchor `troubleshooting.md:208`; GC phase anchors; `storage-layout.md:100-102` table header; "Page 4 of 4"; relative link `part-lifecycle.md:69`; "three bad states" in `index.md:119` and `health.md:2`; `debugging.md:12` "three system tables"; "future janitor"; `blob-protocol.md:15-16` pointer; "26.8" mislabels in `migration.md:513-576` | about 40 lines | none | Removes visible errors |
| 2 | Delete development history that no user ran: PR links, test-stand provenance, GCS test log (keep one line), "before release", "current MVP", "No test covers this case", reader generation 3 section, intra-26.8 rename rows, `CASGCPendingReclaim`, rolling upgrades inside generation 4, `design-history.md`, superseded models in `correctness.md`, "do not occur" enum lists | about -6 k words | low: deletions only | Docs speak in one voice; owner's point 1 |
| 3 | Consolidate the 26.6 upgrade: split `migration.md` into "Upgrade from 26.6", "Move data", "Add and remove servers"; write the ordered runbook (install, verify, bucket copy); move `configuration.md:483-599`, `debugging.md:904-921`, `troubleshooting.md:41-52` there; one 26.6 -> 26.8 name table | about -5 k, +1.5 k words | medium: procedure text must be right; review with the tool's owner | The one legitimate old-version page becomes usable |
| 4 | Glossary and term clean-up: add the glossary; one name per concept (section 6.5); rename the second meanings of generation, tombstone, envelope; stop using `CAS` for compare-and-swap ("conditional write") | +0.8 k words, many small edits | low | Beginners can read every page |
| 5 | Reference pages: settings table with type, range, reload/restart columns and one-line cells; new `SYSTEM CAS` statements page; new offline tools page; `cas_gc.md:63` as a table; `cas_log.md` four tables to one | about -8 k, +4 k words | medium: values must be checked against code | Owner's point 2, reference half |
| 6 | Operations: one daily-health table; monitoring and README deduplicated; troubleshooting as a grouped symptom index; debugging becomes "Investigation"; error-message index | about -20 k, +3 k words | medium | On-call can find the action |
| 7 | "How CAS works" page from `index.md:22-40`, `architecture/index.md`, the crash table and the lease and GC summaries; mark Internals in the sidebar | +2.5 k words | low | Fills the missing middle layer |
| 8 | Cut Internals to present-tense mechanisms: remove code and file names, fix notes, proofs, per-phase cost tables; split `garbage-collection.md` | about -28 k words | low for users; agree with developers where the removed material lives (ADR, code comments) | Owner's point 3 |
| 9 | New capacity and cost page; backup operations content; bucket checklist and IAM policy example | +3 k words | medium: numbers need measurement or derivation | Covers the missing operator topics |

Steps 1 and 2 need no new text and can merge first. Steps 3 and 6 carry the largest benefit for operators. Steps 4 and 5 make every later step cheaper, because pages can link to one definition instead of explaining it again.

## Appendix A. History and changelog passages, per page

Rows as recorded by the readers (`expert/notes-g*.md`), section B of each page. Line numbers refer to `snapshot/`. Corrections after my checks: (1) the unprefixed setting names (`configuration.md:65-67`, `504-512`, `quick-start.md:190`) were documented in 26.6 (`v266 configuration.md:191`): keep as a two-line upgrade note, not "intra-26.8 churn"; (2) the GC phase anchors keep the 26.6 numbering (26.6 had the orphan sweep as phase 18); (3) `troubleshooting.md:24` is 441 words, not about 700.
Additions from my own reading: `configuration.md:101-102` ("may ... disappear entirely before release": delete), `configuration.md:337` ("refused whole requests above about 4000 keys in flight in a test on one fresh prefix": drop the provenance), `index.md:52` (GCS test status: one line), `quick-start.md:56` ("The code enforces the 255-byte maximum without stating a reason": delete), `quick-start.md:189` (`cas-migrate-pool` rechecks the prefix: move to the upgrade page), `part-lifecycle.md:13-14` (code path: delete), `backup.md:15-16` (unshipped backup model at the top: move to status page).

### architecture/garbage-collection.md  (from `notes-g1-gc.md`)

Nothing narrates PRs or "previously". Leakage is of the kind: naming residue of renumbered phases, wording from the replaced design, and internals-as-documentation.

| line | quote | kind | verdict |
|---|---|---|---|
| 154-157 | "`cas-migrate-pool` leaves it on a pool that never ran one." | 26.6-diff (migration artefact) | move to migration page as one line; here keep only "owner 0 / seq 0 = never held, any caller may take it" |
| 207-208 | "Despite the name it does not touch `gc/hb` (that is phase 1);" | id-or-tag (explains a misleading name) | restate: rename the phase, delete the apology |
| 316-319 | "The second is a known redundant `GET` (same generation, attempt and bytes)" (again 1318 "The second read is the redundant one noted in") | design history / known defect | delete from docs |
| 818 | `## Phase 16 — orphan sweep {#phase-18-orphan-sweep}` | id-or-tag (anchor from old numbering) | restate: anchor matches title |
| 847 | `## Phase 17 — namespace cleanup {#phase-16-namespace-cleanup}` | id-or-tag | restate |
| 881 | `## Phase 18 — ref object cleanup {#phase-17-ref-object-cleanup}` | id-or-tag | restate |
| 1394 | `### Phase 16 — orphan sweep {#cost-phase-18}` | id-or-tag | restate |
| 1399 | `### Phase 17 — namespace cleanup {#cost-phase-16}` | id-or-tag | restate |
| 1414 | `### Phase 18 — ref object cleanup {#cost-phase-17}` | id-or-tag | restate |
| 977-980 | "Legacy state without this timestamp resumes a nonempty cursor or permits a first traversal for an empty cursor on the next ordinary fold." | 26.6-diff | delete (or one line on the migration page) |
| 999-1001 | "There is **no separate retired-list object** — condemned entries ride the source-edge run as sentinel rows" | design history (negative statement about a removed design) | delete the negation, keep the positive description |
| 1009-1011 | "**Rounds, not acks, pace the deletion:** ... The heartbeat floor is liveness only and **never** gates a delete." | design history (contrast with an earlier design) | restate as one positive sentence |
| 1156-1157 | "The current implementation does not do that: all shard reducers run sequentially on the lease holder's fold thread" | design history / future talk | delete; keep "reducers run one after another on the leader" |
| 1243 | "`cas_gc_read_concurrency` is rejected without an alias; use `cas_gc_io_concurrency` instead" | intra-26.8 churn (setting rename; the string also exists in v266 configuration.md:109, so check whether 26.6 really shipped the old name) | move to the "Upgrading from 26.6" section of configuration.md, if the old name was ever released; else delete |
| 1251-1252 | "These tables describe the current implementation and expand [what a round costs]" | filler about currency | delete |
| 1458 | "(already in the retired pipeline, deletion scheduled)" | 26.6-diff vocabulary (26.6 GC had retired list + `.meta`; v266 uses "retired" 5 times, now 4) | restate as "condemned" |
Count: 16

Also stale vs 26.6: the whole condemnation model changed (26.6: `.meta` graduation; 26.8: deletion intents, 3 rounds). The page never says so, which is right; the migration page should carry one short paragraph (suspected not there; not checked).


### architecture/design-history.md  (from `notes-g1-gc.md`)

The whole page is history. Entries (all "design history"; verdict: delete page, keep one or two user-relevant rationales elsewhere):

| line | quote | kind | verdict |
|---|---|---|---|
| 19 | "**Generation-in-the-key** (Epoch-Based Reclamation core; blob keys carried a generation" | design history | delete |
| 20 | "**Merkle tree layer** (a `Tree` object kind, `trees/<hash>` prefix" | design history | delete |
| 21 | "**Integer in-degree refcount** (a mutable counter" | design history | keep 1 line in garbage-collection concept ("in-degree is derived, not a counter") |
| 22 | "**Extending zero-copy replication instead of a new mechanism**" | design history, but user-relevant | move the conclusion ("alternative to zero-copy, opt-in per disk") to index.md "Why CAS"; delete row |
| 23 | "**Per-incarnation body keys**" | design history | delete |
| 24 | "**A per-hash marker object as the lifecycle linearizer**" | 26.6-diff (26.6 had `.meta`; 26.8 deletion intents) | one line to migration page if not there; delete row |
| 25 | "**Raw immutable bodies with a three-state tombstone meta**" | design history | delete |
| 26 | "**Conditional blob creation and conditional staged copy**" | design history | delete |
| 27 | "**A persistent, append-only namespace registry for `GC` discovery**" | design history | delete |
| 28 | "**A separate all-shard fence-and-recheck phase per `GC` round** ... roughly 2.4 million requests at 100k tables" | design history | delete |
| 29 | "**A pool-wide sparse ref-id allocator with completeness certificates bolted on**" | design history | delete |
| 33-50 | "## Turns at a glance" table, 17 dated rows ("2026-07-26 | A `LIST` omitting two already-durable ref entries is caught during a soak run") | design history / changelog | delete (changelog of development, dates, incident story) |
| 38 | "A dangling manifest reference ... leads to replacing per-blob protection hints" | design history | delete |
| 46 | "An acknowledged `INSERT` that could be lost is traced to a removed durability guard and fixed" | design history (incident) | delete |
| 50 | "the focused `CaBlobPublishCore` model gates mandatory `HEAD`" | id-or-tag (model name) | delete |
| 54-63 | "## The pattern underneath ... Re-derive the invariant, don't patch the mechanism" | process advice, private-ish | delete |
Count: 28 table rows/bullets (11 rejected-path rows, 17 dated turns) + 3 process bullets = 31


### roadmap.md  (from `notes-g1-gc.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 13-14 | "since a project this deep in adversarial verification collects real dead ends — what was tried and deliberately not shipped" | design history / private voice | delete |
| 16 | "## Shipped" (whole section: feature inventory of releases) | 26.6-diff / changelog | cut: link to index/architecture; keep only differences users must know |
| 20 | "fixed per pool at creation for new writes" | 26.6-diff (hash algorithm change applies to new writes only) | restate: "set at pool creation" |
| 28-30 | "A mutation preserves the source storage type, except that destination capability may change `Packed -> Full`; mutation does not provide `Full -> Packed` conversion." | intra-26.8 detail (belongs to configuration) | move to `configuration.md#enabling-packed-parts` |
| 39 | "(no separate fence-and-recheck phase)" | design history | delete |
| 49-51 | "the regular `gcs_hmac` live tests passed on an earlier build. The `gcp_oauth` live tests and the held-delete and response-loss scenarios have not run against real GCS." | intra-26.8 churn (test history) | restate as one line: "GCS: implemented, not validated against real GCS" and link bucket-requirements |
| 53-56 | "`clickhouse-disks` commands `cas-fsck`, `cas-inspect`, and `cas-gc-dryrun`" | 26.6-diff (`cas-gc-rebuild` disappeared in favour of `SYSTEM CAS GC REBUILD`) | keep list current; no note needed |
| 64-65 | "CI does not supply the credentials required by `test_gcs_live`, so its live cases are skipped" | internal CI detail | delete |
| 69-70 | "this is further along as a design than as an implementation." | status chatter | delete |
| 91-94 | "starting with 26.8 a later release reads a pool written by an earlier one" | legit short compatibility note | keep (one line, link) |
| 102 | "approved but not implemented" | private approval state | restate "not implemented" |
| 110-123 | "## Deliberately rejected directions" (pointer list to design-history) | design history | delete with design-history |
Count: 10 (plus the whole Shipped section as changelog-style)


### operations/debugging.md  (from `notes-g2-debug.md`)


| line | quote | kind | verdict |
|---|---|---|---|
| debugging.md:232-233 | "or a 26.6.4 decommission deleted the slot; a decommission of this version keeps it" | 26.6-diff | move to migration page as short 26.6 note (the 26.6.4 patch number is not in the release tag; say "a 26.6 decommission") |
| debugging.md:382-383 | "This summary-only form has no per-object `--detail` equivalent yet" | roadmap word | restate as current ("per-object output needs offline `cas-fsck --detail`") |
| debugging.md:458 | "No build writes such an object." | design assertion | keep (short), but cut "build" wording |
| debugging.md:459 | "or `gc/state` is below generation 4, which every `GC` round refuses, so the `pending` rows were not checked" | 26.6-diff | move to migration page; user-level wording: "a pool not yet migrated from 26.6" |
| debugging.md:464 | "`legacy_markers` ... A `.meta` object beside a body, left from the marker protocol ... `cas-migrate-pool` removes them; `cas-fsck --fix legacy-markers` removes any that remain. It is the only fix mode" | 26.6-diff (the `.meta` marker exists in v266 architecture pages) | restate as current in one row; move the removal recipe to migration |
| debugging.md:466-473 | "On a local object storage, which `cas-fsck` opens read-only and which then refuses every delete, `--fix legacy-markers` is refused ... `legacy_markers_changed`; run the fix again." | 26.6-diff, tool detail | move to migration page (marker removal) |
| debugging.md:486 | "On a pool that `cas-migrate-pool` migrated before any GC ran, `gc/state` holds a lease that was never held, and a manual run takes it at once." | 26.6-diff | move to migration page |
| debugging.md:639 | "was written by a newer build (also: it holds a mandatory field this build does not know) or is below generation 4" | 26.6-diff (generation) / forward-compat | restate: "a newer server wrote it" ; drop "generation 4" |
| debugging.md:652-655 | "A 26.6 build does not open a pool of this build at all: `_pool_meta` names `min_reader_generation` 4, and a 26.6 build reads up to generation 1. It refuses with `CAS pool meta: pool requires reader generation 4 ...`" | 26.6-diff | keep as ONE short note on the migration page; here delete (it is in the GC REBUILD section, unrelated to rebuild) |
| debugging.md:678-679 | "`cas-fsck` and the other tools of this build refuse a pool below generation 4: inspect such a pool with the build that writes it, or migrate it first" | 26.6-diff | restate in one short sentence with a link; drop "generation 4" |
| debugging.md:742 | "`Failed` and `Cancelled` do not occur: a failed or stopped round raises instead. `Queued` is the answer of `SYSTEM CAS GC REBUILD` and does not occur here." | shared-enum noise | delete the "do not occur" lists |
| debugging.md:782 | "`Skipped`, `Conflict` and `Deferred` do not occur" | shared-enum noise | delete |
| debugging.md:866 | "`Skipped`, `Conflict` and `Deferred` do not occur." | shared-enum noise | delete |
| debugging.md:886 | "`Conflict`, `Deferred` and `Failed` do not occur: a run that cannot migrate the pool throws." | shared-enum noise | delete the negative list |
| debugging.md:895 | "the raise of the floor to `3` on a pool below it, and the `gc/state` rewrite that landed" | intra-26.8 churn (26.6 reads generation 1, floor 3 never shipped) | delete; say only "floor raised to 4" |
| debugging.md:904-921 | whole section "Upgrading a pool with GC enabled": "A build that uses blob deletion intents refuses to mount a pool of an older generation ... An older GC leader that is still mounted when a server of this build stamps a namespace cannot read that namespace's `_ckpt` ... `checkpoint_undecodable` hold" | 26.6-diff + mixed-version | move to migration page (already duplicated by migration.md#migrate-generation-4 and #migrate-generation-4-residuals); delete here |
| debugging.md:920-921 | "The decommission tool opens the pool with the server's CAS disk configuration and never admits a new `cas_blob_hash` into the pool" | misplaced, no history | move to migration page decommission section |
| debugging.md:249-250 | "Do not collapse these into a generic timeout: the action differs by reason, and only `LeaseDeadlineExceeded` and `RequestDeadlineExceeded` are about a deadline." | review-round residue (answers a reviewer, not a user) | delete |
| debugging.md:246-247 | "empty: the renewal ended through a path that assigns no reason. That is a defect to report with the surrounding rows, not an operator condition." | internal defect admission | keep as one short line ("empty: report a bug"), cut the rest |

Count: 19


### operations/troubleshooting.md  (from `notes-g2-debug.md`)


| line | quote | kind | verdict |
|---|---|---|---|
| troubleshooting.md:42 | "`legacy_markers` is nonzero on a generation 4 pool ... `.meta` marker objects left from an older generation ... Harmless. ... `cas-migrate-pool` does" | 26.6-diff | move to migration page; delete row (the symptom is a counter that nothing reads) |
| troubleshooting.md:41 | "`SYSTEM CAS GC RUN` on a freshly migrated pool does nothing ... A pool that never ran a GC holds a lease that was never held" | 26.6-diff | move to migration page |
| troubleshooting.md:48 | "`cas-migrate-pool` refuses with `changed during the migration` or `moved during the migration`" | 26.6-diff (migration refusal) | move to migration#migrate-generation-4-refusals (already linked); delete row |
| troubleshooting.md:49 | "`cas-migrate-pool` refuses with `identities are not comparable`, `leaves no room for blob intent keys` or `cannot serve as a blob identity`" | 26.6-diff | delete row (link target holds it) |
| troubleshooting.md:50 | "`cas-migrate-pool` fails with `could not be confirmed`" | 26.6-diff | delete row, move to migration page |
| troubleshooting.md:51 | "`cas-migrate-pool`, a writable mount or pool creation fails with `CasProbe: ...` and `grant ... on '<pool>/blob-intents/'`" | mixed; migration part is 26.6-diff | keep the pool-creation half in bucket-requirements; delete here |
| troubleshooting.md:52 | "`pool is at reader generation <n>, this build needs 4` or `reads only generation 4` | The pool was not migrated yet | Inspect it with the older build's tools" | 26.6-diff | keep ONE row (a 26.6 pool on a 26.8 server); drop "generation" jargon |
| troubleshooting.md:55 | "`decommission is not finished`, `previous life remains`, `still running`, `kept changing`, `no server uuid` or `cannot rejoin`" | member lifecycle detail, partly 26.6.4-retired ids (see migration.md:674) | move to migration#rejoin, leave one link |
| troubleshooting.md:56-57 | "`IdentityLost` after a remount, with `the owner moved from life N to life M`" / "`was decommissioned while this process was fenced`" | identity-lifecycle detail | keep one row; the "life N to life M" wording is jargon |
| troubleshooting.md:30 and 241 | the `NO_REPLICA_HAS_PART` relink message is told twice (row 30 and table row at 241) | duplicate | keep the "normal noise" table only; delete row 30 |
| troubleshooting.md:24 | "`isDefinitelyRefusedWrite` definite-failure list (only malformed-request, entity-too-large, and access-denied that no credential refresh can fix are), so they classify as ambiguous" | design detail (code identifier) | delete identifier; say "5xx answers are retried" |
| troubleshooting.md:325-326 | "The current protocol retries the whole chain with bounded backoff; it does not preserve per-step progress." | implied history ("current protocol") | restate as "A failed remount restarts from the first step with bounded backoff." |
| troubleshooting.md:328 | "The default-level log policy is intentionally bounded: one warning on the first transition to retry, then one recovery info or terminal fence warning, plus one final line per whole-chain remount attempt." | design rationale | shorten to one sentence, drop "intentionally" |
| troubleshooting.md:374-375 | "On a test stand the upload stopped within seconds. That is a measured time, not a bound." | test-bed anecdote | delete |
| troubleshooting.md:62 | "both are diagnostic kill switches, not steady-state settings" | fine | keep |
| troubleshooting.md:59 | "this is a one-shot job design, not a `CAS`-specific bug" | design defence (not CAS) | delete (non-CAS content) |
| troubleshooting.md:63 | "this is a general high-fan-out-merge limit, not specific to content addressing" | non-CAS content | delete row or move to a generic page |

Count: 16


### docs/en/antalya/cas/operations/monitoring.md  (from `notes-g3-monitoring.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 362 | "no fold has run on the pool since this feature was introduced, or this server has not yet read the adopted fold" | intra-26.8 churn (CASPool* absent in v266) | restate: "no fold has run since the pool statistics exist" -> "no fold has been adopted yet" |
| 363 | "a server without this feature led the last fold. The pool shows nothing until a server with it leads a fold. The older server reads and deletes the object's generation like any other and does not fail" | 26.6-diff (mixed 26.6/26.8 leaders) | move to migration page as a 2-line note |
| 393 | "Blobs in the deletion pipeline: candidates, pending and standing rows. Replaces `CASGCPendingReclaim`" | intra-26.8 churn (name not in v266) | delete the sentence |
| 466 | "The fold seal that the fold continued from has no value for the figure. An older server wrote it, or an earlier fold left the figure unknown" | 26.6-diff (partly) | keep the cause, drop "older server" or point to migration |
| 512-515 | "#### Upgrade {#pool-statistics-upgrade}" / "After an upgrade the figures are `NULL` until every server that can lead GC runs this version and one `SYSTEM CAS GC REBUILD FORCE` has run" | 26.6-diff | move to migration.md (health.md L144 and README L168/180 repeat it) |
| 190 | "A monitor must accept an enum label it does not know: during an upgrade, servers of two versions answer." | 26.6-diff | keep (one line, useful) |
| 287 | "in a recorded burst of 20,000-row inserts, one renewal per server took 14 to 20 s because of a store 503 and still ended `Ok`" | design history / test anecdote | delete; say "one failed renewal that a retry settles is normal under store load" |
| 785 | "In a 100 s store outage the pause began 24 to 30 s after the outage and the rule fired about 60 s after it." | test anecdote | restate as the formula (lease minus write reserve) or delete |
Count: 8


### docs/en/antalya/cas/operations/health.md  (from `notes-g3-monitoring.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 333 | "no other server counter, metric or table column splits them today" | soft "today" (roadmap hint) | restate: "they are not split in the server; use the store's access log" |
Count: 1


### utils/cas-monitoring/README.md  (from `notes-g3-monitoring.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 30 | "Pool statistics come from the `statistics_*` columns of `system.cas_gc`, which older releases lack." | 26.6-diff (columns absent in v266) | move to migration as one line, or delete; keep the rolling-upgrade failure as a note there |
| 145-149 | "Rules that only have synthetic tests (no real fault run triggered them): ... A separate manual run with the operator's metrics exporter (version 0.28.0, run outside Kubernetes) confirmed ..." | test history | move to alert-scenarios/README.md |
| 151-153 | "Every rule of both files has a promtool test. In `cas-alerts-operator.yml` the tests with two pools use the same `chi` in two namespaces ..." | test internals | move to alerts/tests |
Count: 3


### operations/migration.md  (from `notes-g4-setup.md`)

Classification key: "26.6-diff" = old name existed in v266 (legit in a migration page, but should be short); "intra-26.8 churn" = old name not in v266, no user ran it.

| line | quote | kind | verdict |
|---|---|---|---|
| 168-170 | "The new default lease is 40 s. A server built before the declared-lease rule (before `v26.6.8.20003`; in the 26.8 line, before the merge of https://github.com/Altinity/ClickHouse/pull/2805)" | 26.6-diff + PR number | keep the 26.6 fact (default 30 s -> 40 s, pin needed), delete the 26.8-line/PR clause |
| 168 | heading "Upgrading a pool to the 40 s lease default" | 26.6-diff | keep, shorten to 5 lines and point to configuration.md |
| 185-190 | "A pool at reader generation 3 or higher uses the one-request ref append. ... raises a pool below 3 to 3 at step M6" | intra-26.8 churn (gen 3 is an intermediate format; 26.6 is gen 1, final 26.8 is gen 4) | delete section; one sentence "the tool raises the pool to generation 4" |
| 192-198 | table "Floor raise / Namespace stamp / First append of an epoch / Steady state / Recovery of a quiet namespace" ("A positive append costs 1 request instead of 4") | intra-26.8 churn | delete (design/perf of an intermediate format) |
| 200-209 | "Counters and tools after the upgrade" table: `CASRefRecoveryEpochSealed` "Earlier builds counted one seal per closed epoch"; `CASRefCheckpointFrontierRefused` "Removed"; `CASRefAppendTombstoneWritten` "New"; `cas-inspect` `old_format` | intra-26.8 churn (none of these names in v266) | delete |
| 213-214 | "26.8 builds without deletion intents have ceiling 2 or 3" | intra-26.8 churn | delete; keep only "26.6 builds are refused" |
| 216-219 | "(`at most 3` or `2` on a 26.8 build without deletion intents) ... Between M6 and M8 the message names reader generation 3; after M8 it names 4" | intra-26.8 churn | delete the parenthesis and the M6/M8 wording |
| 222 | "An older GC leader that stays up holds every stamped namespace and suppresses destructive GC steps" | 26.6-diff (what a running 26.6 server does) | keep short, if verified; it is a reason to stop all servers |
| 226-227 | "Fetch-by-relink stays off between versions, as in Upgrading a pool from 26.6.x" | 26.6-diff | keep as one link |
| 234-237 | "`cas-fsck` of this build refuses a pool below generation 4, so this is the last check before the conversion" | 26.6-diff | keep (prerequisite) |
| 266 | "Set it to at least twice the `gc/hb` cadence of the older servers" | 26.6-diff | keep |
| 267 | `--trust-clean-markers` "Pass the option only for a pool known never to have run a 26.6.x GC and never to have had `gc/state` rebuilt" | 26.6-diff | keep; rewrite in 2 sentences |
| 297-310 | "What the tool does": steps M1-M9, 9 rows, 10-90 words each | design record inside a runbook | cut to a 5-line phase list (check, stop-wait, convert, raise, cleanup); the operator needs the points of no return (312-326), not the step internals |
| 355-380 | "Counters, columns and phases after the migration" table of 22 rows: "Now `blobs_scheduled_for_deletion`...", "Renamed as above. The old names are gone: no compatibility columns" | mix: rows with v266 names are 26.6-diff; rows with `entries_intent_confirmed`, `dedup_ratio`, `CASGCPendingReclaim`, `CASEventDroppedContextExpired`, `delete_chunk_jobs_failed` renames are intra-26.8 churn | keep only 26.6-name -> final-name pairs, in the system-table pages; here a link |
| 359 | "`entries_graduated`, `entries_redeleted`, `entries_redelete_failed` ... Now `blobs_scheduled_for_deletion`" | 26.6-diff for `entries_graduated` (in v266 debugging.md); the other two names unverified | restate as "26.6 name -> name" in cas_gc_log.md; delete here |
| 360 | "`pending_deletes` phase metrics `jobs_scheduled`, `jobs_failed` ... Now `blob_delete_jobs_scheduled`" | intra-26.8 churn | delete |
| 361 | "`DeleteScheduledBlobs` phase metrics ... New ... servers with and without them can share a pool and upgrade in any order" | intra-26.8 churn | delete |
| 363 | "`pending_candidates` and `pending_condemned` are gone: `blobs_condemned` of `system.cas_gc` after an `Ok` round is the old `pending_condemned`. `gc_round_attempt_id` and `duration_microseconds` are new" | mixed | delete (columns are in the reference page) |
| 364 | "`clickhouse-disks cas-gc-rebuild` is gone" | 26.6-diff (v266 has cas-gc-rebuild) | keep as one line |
| 365-370 | `SYSTEM CAS DROP POOL MEMBER` / `FSCK` output renames ("`committed_refs_removed` is `refs_removed`", "`dedup_ratio` is gone from the line") | intra-26.8 churn (output columns were reshaped during 26.8; `dedup_ratio` absent in v266) | delete |
| 371 | "`cas-gc-dryrun` output ... (were lowercase)" | intra-26.8 churn | delete |
| 372 | "`cas-migrate-pool` summary line ... `is_migrated` and `is_completed` are new on the line; they were only in the closing sentences" | intra-26.8 churn: the tool itself is new in 26.8, so its summary line has no 26.6 predecessor | delete |
| 373-375 | "`phase_metrics` keys `graduated`, `redeleted`..."; "`CASGCCondemnMarkerUnconfirmedCarry`, ... Removed: nothing writes or reads a marker"; "`meta_pool_wait` phase ... Removed" | mix; markers are 26.6 | keep one line "metrics of the legacy markers are removed" |
| 376 | "`CASGCPendingReclaim_<disk>` asynchronous metric | Removed. It was condemned minus deleted blobs of this process since it started, so it reset at a restart and was wrong" | intra-26.8 churn (not in v266) | delete |
| 377-380 | "`ListDeletionIntents` phase | New", "`CASGCIntentCreatesUnconfirmed` ... New" | intra-26.8 churn / "New" in a migration page = changelog | delete (reference pages already list them) |
| 382-386 | "To detect failed body-delete requests, use `phase_metrics['delete_chunk_jobs_failed'] > 0`..." | reference/monitoring | move to monitoring.md |
| 388-391 | "A server logs a warning at start when `cas_gc_meta_pool_size` or `cas_gc_round_graduation_budget` is set... The value of `cas_gc_round_graduation_budget` applies to `cas_gc_round_intent_create_budget`" | 26.6-diff (both settings in v266 configuration.md) | keep, 1 line, in configuration.md#protocol-version |
| 399 | "the pool is already migrated and the tool cannot undo it" | current | keep |
| 453-509 | whole section "`system.cas_gc_log` columns" ("Old"/"New" tables of columns and 18 phases) | 26.6-diff for most rows (`event_type` Start/Phase/Finish, `round_id`, `outcome`, `fold_reduce`, `pre_fold_ref_drain` are in v266); `entries_intent_confirmed`, `entries_bodies_deleted`, `entries_body_delete_failed`, `entries_graduated` aliases are not | restate: keep one table "26.6 name -> name" for what a dashboard may read; drop the `entries_*` rows; or move to cas_gc_log.md |
| 455 | "A server with the new structure renames the old table to `cas_gc_log_N`" | 26.6-diff, user-visible | keep |
| 482-483 | "`outcome` was `Enum8`; `status` is `LowCardinality(String)` ... `status = 'Aborted'` matches no row" | 26.6-diff gotcha | keep |
| 511-544 | "## `system.cas_mounts` and the disk tables": "In 26.8, `system.cas_mounts` held both the mount slots ... Now there are three tables"; table headed "26.8 `system.cas_mounts` | Now"; "In 26.8, a disk had one row with empty slot columns in four cases" | the old table is the 26.6 table (v266 has `cas_mounts` with `lifecycle_reason`, `wedged_namespace_count`, `pending_reclaim`), but the page calls it "26.8" three times: wrong release label; rows `build_sequence_watermark ... where 26.8 showed 18446744073709551615` | restate with label "26.6"; delete the "NULL vs 0" and "UINT64_MAX" details; keep a short 26.6->now mapping |
| 548-551 | "| 26.8 | Now |": `CASGCWedgedNamespaces_<disk>` -> `CASNamespacesWedged_<disk>`; "A series per cache disk over a CAS disk | Gone" | intra-26.8 churn (`CASGCWedgedNamespaces` not in v266; cache-disk series not in v266) | delete |
| 553-577 | "## `system.cas_log` columns": "The profile event `CASEventDroppedContextExpired` is removed"; table "| 26.8 | Now |" (`event_type` snake_case, `object_kind`, `object_hash`, `detail`) | the old columns are 26.6 (v266 cas_log has `blob_put`, `object_kind`, `object_hash`) but labelled "26.8"; the profile event is intra-26.8 churn | relabel "26.6"; delete the profile-event sentence; keep the table in a shortened form |
| 576 | "`!=` with a 26.8 `outcome` value is an exception" | wrong label | relabel or delete |
| 604 | "Pools written by earlier builds can hold such ids." | 26.6-diff | keep (but say "26.6") |
| 674 | "the id was retired by 26.6.4 or the object was deleted by hand" | 26.6-diff | keep |
| 709-718 | "### Upgrading and downgrading": rows "retired by 26.6.4", "A 26.6.4 decommission that stopped midway", "Flat 26.6.4 staging keys" | 26.6-diff | keep (good short form); rename heading "Members created by 26.6" |
| 717-718 | "A pool this build opens is at reader generation 4, and a 26.6 build refuses it ... Do not plan a downgrade" | 26.6-diff | keep, move to the top of the upgrade procedure |
| 722-723 | "Pools created by earlier builds can hold such an id" | 26.6-diff | keep, say "26.6" |
| 435-451 | "What the migration does not cover" four bullets | design/risk record | cut to 2 sentences: do not leave an old server paused; in-flight deletes |

Intra-26.8 churn count (rows that describe names no user saw): lines 185-209 (3 blocks), 213-219, 360-361, 363 (part), 365-372, 373 (part), 376, 377-380, 548-551, 553 (event) ,  ~17 rows.
Count: 44 (rows above, counting each table row group listed separately; of them 17 are intra-26.8 churn, 8 are 26.6-diffs that belong in a short note, rest are keep-with-edit).


### bucket-requirements.md  (from `notes-g4-setup.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 33 | "the probe checks that the token of its own scratch object does and refuses the writable mount, pool creation and `cas-migrate-pool` otherwise" | 26.8 tool name in a requirement; tool is migration-only | restate: "refuses the mount" (drop the tool name) |
| 116-118 | "A writable mount and pool creation ... and `cas-migrate-pool` check these rights before they write" | upgrade-only | keep one link to the migration page; drop the tool from the contract page |
| 120-122 | "recorded in `_pool_meta` when the pool reaches generation 4" | design/format version (intra-26.8) | restate: "recorded in `_pool_meta`" |
| 182 | "run `cas-migrate-pool` instead, which removes the legacy markers of a migrated pool" | 26.6-diff (legacy markers) | move to migration page |
| 208 | "once when a namespace first receives a generation 3 write (the upgrade stamp)" | intra-26.8 churn | delete |
| 251-255 | "The regular `gcs_hmac` live tests passed against real Google Cloud Storage in September 2026, on an earlier build. The release gate remains open: the `gcp_oauth` live tests and the held-delete and response-loss scenarios have not run" | test-status log, dated | restate as one line in the table ("GCS: supported with `gcs_hmac`; `gcp_oauth` not yet verified") or move to roadmap.md |
| 260 | "The regular `gcs_hmac` live tests passed on an earlier build. The `gcp_oauth` live tests and the held-delete and response-loss scenarios have not run against real GCS" | same | delete from table |
| 262 | "RustFS 1.0.6 passes ... Garage was evaluated and rejected because it silently ignores conditional operations." | evaluation history | restate: "Garage does not enforce conditions: unsupported" |
| 244-246 | "measured against a bucket in another region, a `SELECT` issued about 725 ranged reads and took 3.6 seconds at the median and 15.7 seconds at the 99th percentile" | one-off measurement | keep one clause, drop numbers' provenance or move to tuning |
| 199-201 | "Measured against a live bucket from this codebase, it begins to bite at approximately one mutation per second" | measurement provenance ("this codebase") | keep the number; delete "from this codebase" |
| 180, 182 | "Whether a particular IAM policy suffices was not exercised." / "Whether a policy limited to read rights suffices for the read tools was not exercised against a real store." | test-status hedge | delete or turn into advice ("test your policy on a scratch pool") |
Count: 11 (of which 0 are pure 26.8 PR/ID leaks; 3 are intra-26.8 format leaks: 33, 120, 208).


### bucket-layout.md  (from `notes-g4-setup.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 46 | "Rewritten when a new hash is admitted (`cas_blob_hash_allow_new`) and by `cas-migrate-pool`" | migration-only mention | delete the tool |
| 48 | "The `GC` leader, and `cas-migrate-pool`" | same | delete |
| 55 | "Never. They stay after `SYSTEM CAS DROP POOL MEMBER`" | current | keep |
| 56 | "Loose files outside parts. A new pool has none" | implies old pools had some (26.6 layout) | restate: "Usually empty" or keep one clause |
| 63-77 | heading "Temporary files of older builds": "An older build wrote the temporary file of a blob next to the blob ... Such a file stays after an upgrade. No start, `GC` round or `cas-migrate-pool` run removes it." | intra-26.8 churn (the `.publish-<uuid>.tmp` naming appears in v266 only in roadmap.md and manifests-and-refs.md, not as a layout item; a user on 26.6 with local object storage may have them, so verify), plus a 5-step cleanup procedure | if 26.6 wrote them: move to migration.md as a short post-upgrade step; else delete |
| 60 | "A file left by a process that stopped mid-write stays: no reader uses it. Delete it by hand while the server is stopped" | current, but contradicts "Never touch the pool by hand" (line 16) | restate with an explicit exception in the "never touch" list |
| 68 | "every full scan reports a nonzero `keys_unparsable`: `SYSTEM CAS FSCK` returns `status = Failed`" | tied to the older-build leftover | goes with the move |
Count: 5 (46, 48, 56, 63-77, 68).


### tuning.md  (from `notes-g4-setup.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 113 | "Pool with older builds: keep `cas_mount_lease_ttl_ms = 30000` on every server until all servers are upgraded." | 26.6-diff | keep as a short note, but link to the migration page (the lease pin section there is the owner) |
| 79 | "Existing parts keep their format. A later merge uses the new limit." | current | keep |
| 32 | "Check the old staging prefix before you change the backend or retire a server root" | current advice (not history) | keep |
Count: 1.


### operations/backup.md  (from `notes-g4-setup.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 15-16 | "The `CAS`-native backup model — `snapshot` / `mirror` / `fetch` / `restore` — is designed but not implemented and is not wired into the SQL surface. See the roadmap." | roadmap/design status, in v266 too | keep as one line or move to roadmap; do not name unshipped commands at the top of an operations page |
| 141 | "The `CAS`-native backup model (`snapshot` / `mirror` / `fetch`) is not implemented." | same, repeated | delete (duplicate of 15-16) |
| 44-46 | "This mechanism lives in the process's memory and does not survive a server restart." | current | keep |
Count: 2.


### antalya/cas/configuration.md  (from `notes-g5-reference.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 65-67 | "leaves every other key, apart from the temporary unprefixed aliases described below, to its relevant consumer." | intra-26.8 churn (v266 has no unprefixed keys) | delete |
| 123 | "`cas_gc_read_concurrency` is rejected without an alias; use `cas_gc_io_concurrency` instead." | intra-26.8 churn (name absent from v266) | delete |
| 123 | "The default `48` permits three times as many concurrent pool requests as `16`, including conditional blob `DELETE`s." | 26.6-diff (v266 default 16) | move to migration page as one short note |
| 130-140 | "When every server of the pool runs a build with this rule, mixed values are safe in any order ... A server built without the rule waits only its own lease and can fence a holder..." | 26.6-diff patch rule / mixed builds | move to migration page, 2 lines |
| 203-205 | "(derived, not measured)" | test-stand provenance | delete |
| 207-216 | table column "Source" ("30 s and 120 s measured; 40 s derived ..."), "The measured cells come from one test-stand run per lease" | test-stand provenance | delete column and paragraph; keep the numbers |
| 260 | "Downgrade to a binary without CAS Packed support is not supported in the current MVP." | project-stage wording | restate: "Downgrade is not supported." |
| 262-263 | "Such an older binary also rejects the unknown `cas_allow_packed_parts` key even when its value is `false`." (also 252-254) | 26.6-diff (26.6 lacks key) but also mixed-version advice | keep one sentence; delete the 3-step rolling upgrade (26.8 forbids mixed pools, line 587) |
| 305-310 | "Raising the two settings above removes that churn, with no measured cost." | provenance | restate without "measured" |
| 476-481 | "During a rolling upgrade within pool generation 4, set `cas_orphan_manifest_sweep_interval_sec` explicitly only after all servers ... An older GC leader preserves `manifest_sweep_cursor` ..." | intra-26.8 churn (setting new in 26.8, 26.6 has no generation 4 pool) | delete |
| 485-490 | "This build requires generation 4 when opening a pool. Servers that only support earlier protocol generations refuse a generation 4 pool. Builds that support generation 4 can share the pool during the sweep schedule rollout." | intra-26.8 churn (last sentence); first two are 26.6-diff | keep first sentence only, link migration |
| 492-498 | "Two settings are retired. They stay declared so existing configurations still load ... `cas_gc_meta_pool_size` / `cas_gc_round_graduation_budget`" | 26.6-diff (both in v266 table) | keep, but 2 lines under migration, not in the reference |
| 504-512 | "The unprefixed spelling of a `CAS` setting is accepted and reported at server startup. It will stop being accepted" (whole section "Migration from unprefixed keys") | intra-26.8 churn (no unprefixed names in v266) | delete section |
| 526-538 | "Compared with older builds, these defaults move: ... from `30000` to `40000` ... from a fixed 90 s ... from `5000` to `0`" | 26.6-diff (30000 and 5000 in v266) | move to migration page as a short list; "fixed 90 s" only in v266 blob-protocol text |
| 540 | "A server that runs with default settings therefore changes its lease when it is upgraded." | 26.6-diff | keep once in migration |
| 542-544 | "A build without the declared-lease rule (before `v26.6.8.20003`; in the 26.8 line, before the merge of https://github.com/Altinity/ClickHouse/pull/2805)" | pull request URL, intra-26.8 | delete the PR clause |
| 549-568 | "**What happens without the pin.**" nine bullets on 40 s holder vs older server, ends "No test covers this case." | 26.6-diff + internal assurance note | cut to 3 sentences in migration; delete "No test covers this case." |
| 570-571 | "**Pools where every server has the rule.** ... mixed values are safe there." | mixed builds | delete (repeats 130-140) |
| 573-575 | "`cas_request_window_ms` is unknown to older builds, which refuse to load the disk with `UNKNOWN_SETTING`. Set it only after every server ... remove it before a downgrade." | 26.6-diff / mixed pool | keep one line |
| 577-581 | "**Long attempt envelopes.** A writable disk opens only when ..." | current behaviour in an upgrade section | move to the `cas_request_window_ms` row |
| 583-591 | whole section "Upgrading a pool from 26.6.x" incl. "replication protocol version 11 ... advertises 10 plus the `relink_confirm` capability" | 26.6-diff (legit) but duplicates operations/migration.md and includes wire-protocol detail | replace by a 3-line pointer; keep nothing about wire versions |
| 585 | "the point of no return is step M6, which raises the reader floor to 3" | id-or-tag (M6, "reader floor 3") | restate in plain words or delete |
| 593-599 | section "Upgrading the snapshot generation setting": "Set `2` or more on every server that can be GC leader before the first upgraded server joins." | 26.6-diff, and contradicts 587 ("no mixed-version operation") | merge into the table row (already says 0 refused, 1 becomes 2); delete section |
| 636-638 | "After an upgrade, a server that already has one of these limits set starts to pace `CAS` uploads." | 26.6-diff | keep, one sentence |

Count: 22 rows (about 1600 words of upgrade/mixed-build material: lines 130-140, 476-490, 504-599 = roughly 1500 words, 15% of the page).


### operations/system-tables/cas_log.md  (from `notes-g5-reference.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 198 | "the manifest of an unfinished part is missing. Despite the name, it is not still being written: it was written and then lost" | naming wart apologised in docs (not history) | restate plainly; consider renaming the reason in code |
Count: 0 strict history; 1 near-miss. (The page is clean: it does not mention 26.6 columns; migration.md l.553 "`system.cas_log` columns" carries the mapping.)


### operations/system-tables/cas_gc_log.md  (from `notes-g5-reference.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 21-22 | "A server whose table has an older structure renames that table to `cas_gc_log_N` and creates a new one." | 26.6-diff (v266 table has a different schema) | keep as one note (useful); also point to migration.md#cas-gc-log-columns |
Count: 1. (Rest is current behaviour.)


### operations/system-tables/cas_gc.md  (from `notes-g5-reference.md`)

No passages. Count: 0.


### operations/system-tables/cas_disks.md  (from `notes-g5-reference.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 71-72 | "A monitor must accept a `state` or `lease_renewal_state` value it does not know: during an upgrade, servers of two versions answer." | mixed-version note (26.8 allows no mixed pools per configuration.md:587; general forward-compat advice) | restate as "new values may be added" |
Count: 1.


### operations/system-tables/cas_pool_members.md  (from `notes-g5-reference.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 66-67 | "Enum values keep their numbers and only grow. A monitor must accept a label it does not know: during an upgrade, servers of two versions answer." | mixed-version note | restate as "new values may appear" |
Count: 1.


### architecture/index.md  (from `notes-g6-arch.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 18-19 | "It is still experimental: settings and the SQL surface can change between releases. Starting with 26.8 a later release reads a pool written by an earlier one" | 26.6-diff (compat policy, not a change narrative) | keep (one short compat note; it is the right place), but move the sentence out of the intro paragraph |
Count: 1 (borderline; no real history leakage). Page also says "Design history" link at 115, which is a link to a history page, not leakage.


### architecture/mounts-and-leases.md  (from `notes-g6-arch.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 10 | "Page 4 of 4 in the CAS architecture set." | stale id (set is 13 pages; also in v266) | delete |
| 69 | "The retirement counts on its own: a tombstone written by 26.6.4 drops `owner_life`." | 26.6-diff (26.6.4 only; v266 copy has it too) | move to migration page as short 26.6 note, or delete: no user can hold a 26.6.4 tombstone unless they migrate |
| 94 | "(checked first: an id retired by 26.6.4 has neither)" | 26.6-diff | move to migration note |
| 108 | "the id was retired by 26.6.4, or the object was deleted by hand" | 26.6-diff | keep (refusal-table cause) but say "26.6.4 or earlier" once |
| 127-128 | "a later GC fence preserves the observed ID, while reclaim and successor bodies mint new IDs" | design detail | delete (impl.) |
| 201-206 | "When every server of the pool runs a build with this rule, mixed values are safe ... A server built without the rule waits only its own lease and can fence a longer-lease holder" | 26.6-diff (default TTL 30 s in 26.6, 40 s now; v266 line 146) | restate as current behaviour + short migration note; link is the right call |
| 201 | "A configured value above 10 minutes ... is clamped" | current | keep |
| 243-244 | "Allocators of 26.6.4 write no nonce, so two of them can still collide. 26.6.4 readers skip the field." | 26.6-diff | move to migration page |
| 289 | "Clean farewell without the field (an older build)" | 26.6-diff | keep one row, rename "written by 26.6" |
| 243 | "Each bump ... also writes a fresh random 128-bit `allocation_nonce`" | not history; impl. detail | cut to one sentence |
| 258-259 | "The implementation does not expose a single named durable-slot enum" | design remark about code | delete |
| 303-306 | "Neither is a literal source enum — the durable slot is derived ..." | design remark | delete |
| 245 | "The absent-epoch branch of `allocateWriterEpoch` is deliberately paranoid" | impl. commentary | delete |
| 365-368 | "The renewal worker does not fail on the server memory limit ... Conditional writes upload on the thread that issues them. Their write buffer opens at the object's size, capped at 1 MiB" | code detail (looks like a fix note) | delete or move to code comment |
| 358-363 | "`scheduleRemount` increments a requested-generation latch ... `ParkRequested` ... `Parked`" | code internals | delete |
| 354-356 | "No incident path constructs a thread." | fix-note residue | delete |
Count: 15 (3 clear 26.6 version notes, 1 default-change, 1 stale "Page 4 of 4", 10 code-internal/fix-note passages)


### architecture/manifests-and-refs.md  (from `notes-g6-arch.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 97-98 | "Phase 16 can delete that body after the round commits the retirements." | id-or-tag (GC phase number, defined only in garbage-collection.md) | restate: "the delete phase" |
| 100-116 | "The page reads an initial catalog cut `K0`... a second cut, `K1`..." (3 paragraphs) | intra-26.8 churn: the K0/K1 rule has no counterpart in v266 and reads like a fix description | restate as one sentence ("a candidate is skipped if its namespace row changes while the page is processed"); move detail to code comment |
| 112-116 | "The second cut costs one extra catalog `GET` per page with tentative candidates ... increment `skipped` without refilling the nomination budget or rolling back the decision cursor" | design detail | delete |
| 141 | "phase 16: HEAD, compare with the frozen token" (diagram) | id-or-tag | reword |
| 158-159 | "This is the same adopt-before-delete safety ordering as owner removal; here the retirements come directly from the frozen body rather than from a ref-log minus-one." | design history/comparison | delete |
| 226-229 | "move (a committed ref changes its name, keeping its manifest; format generation 2)" | 26.6-diff (format generation) | keep as a format note only if a reader may meet gen-1 objects; otherwise delete the tag |
| 322 | "Tombstone without `!next_epoch` (written by generation 1 or 2)" | 26.6-diff (old objects still readable) | keep (one row; operators may still hold such pools after migration), say "written by 26.6" |
| 352-354 | "If recovery is about to write a tombstone and the `_ckpt` is below generation 3, it first replaces it with the generation 3 body" | 26.6-diff (migration of checkpoint format) | move to migration page or delete |
| 366-369 | "A quiet namespace costs 6 reads after admission, and 1 more request ... Cold admission adds 2 catalog reads that the 6 does not include." | design detail (request accounting) | delete or move to tuning |
| 86-88 | "deliberately skips the precommit target once a precommit was even attempted ... would clamp `GC`'s fold barrier forever" | design rationale | delete |
| 231-233 | "There is no append-to-object and no `CAS`-swapped mutable pointer anywhere in the ref lane." | design remark (negation of older design) | delete |
| 267-271 | "The **wedge** is the mechanism ..." | defined term, keep one sentence |
| 288-290 | "the lane moves to `NeedsRecovery`" | impl. state names | delete |
| 389-396 | "Namespace removal has no physical-empty handshake." | design history (negation of removed mechanism) | restate positively |
Count: 11 (1 phase tag, 3 K0/K1 fix-narration, 3 generation/format notes, 2 negation-of-old-design, 2 comparison/rationale)


### architecture/blob-protocol.md  (from `notes-g6-arch.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 19-22 | "The protocol is generation 4 of the pool format. A pool below generation 4 is refused at every open and is converted once, offline, by `clickhouse-disks --query 'cas-migrate-pool'`" | 26.6-diff (26.6 pools are earlier generation) | restate: "A pool written by 26.6 must be migrated first" + link; drop "generation 4" tag |
| 22 | "Servers of different protocol versions never share a pool." | 26.6-diff | keep (one line) |
| 87-95 | "The request that creates the object ... is never resent by the S3 client after an ambiguous outcome; resends after a definite refusal, such as expired credentials or a redirect, stay." | fix-note residue (client retry policy) | delete from concept page |
| 96-97 | "`BlobSource::beginPublication` consumes the shared, monotonic `publication_attempted` state before backend I/O. A lost response cannot re-enable verbatim copy on a later attempt." | code internals / fix note | delete |
| 99-104 | "the loop has no time limit of its own; 8 attempts are its count. An attempt already started can run longer ..." | fix-note residue | restate in 1 sentence |
| 74-76 | "a transition deletes the old intent after condemning the new body" | design detail | delete |
| 265-267 | "**One asymmetry worth flagging:** on a local emulated disk `publishBlob` materializes the full `[header][payload]` in memory." | design remark | keep as a note on local emulated disk only if documented as unsupported |
| 258-260 | "A round whose destruction is suppressed (an anomaly, a hold, an incomplete frontier ...)" | design detail | delete here (GC page) |
| 301-319 | "Deterministic artifacts" section (~280 words) | design record | move to garbage-collection or delete |
| 323-324 | "the deliberately bare `gcs_max_conditional_put_bytes` is an S3 client setting" | naming apology | delete |
| (no PR numbers, no CAS-NNN ids found) |
Count: 8 (1 version note kept, 7 fix-note/design-detail residue)


### architecture/namespaces.md  (from `notes-g6-arch.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 14-15 | "`srv1/store/<u3>/<uuid>@cas@` ... `srv1/data/<db>/<tbl>@cas@` otherwise" | current | keep (concrete) |
| 97 | "bounded at 32 loop attempts" | impl. detail | delete |
| 100-101 | "Each decision mints a new `life_id`. An attempt of unknown fate is decided again on a fresh read and is never resent." | fix-note residue | delete |
| 119-137 | "A failed cold admission ... often has no opener coming back ... cancels up to 16 rows ..." (2 paragraphs, ~330 words) | intra-26.8 churn (cancel path absent in v266) | restate as 2 sentences: "A creation that fails leaves a `Creating` row; GC or the creating server removes it"; keep the link to debugging page |
| 149-177 | "When the drop fails before the row is `Removing`..." (4 blocks, ~330 words) | intra-26.8 churn (no "may still land" in v266) | move to troubleshooting/debugging; keep 3 sentences |
| 71-73 | "The persisted state words ... are append-only, exactly like every other persisted enum in `CAS`: a catalog object written by one build is read by another" | design rule (compat policy) | delete |
| 207-208 | "The janitor is leak-only ... Cancelling a manual round's query can end the round as `Cancelled` after its commit." | intra-26.8 churn / fix-note | delete |
| 213-214 | "internally this is a misuse `LOGICAL_ERROR`, because the higher-level open loop ... filters that case out first" | code internals | delete |
| 202-205 | "`GC` phase 2", "phase 15", "phase 17" | id-or-tag (phase numbers) | name the phase |
| 187-189 | "there is no physical listing and no `Pending`/`Completed` handshake" | design history (negation of removed handshake) | delete; same issue at manifests-and-refs.md:389 |
| 32-37 | "`NamespaceLifeId` deliberately has no default construction ... a compile error, not a runtime aliasing bug." | design history / code design | delete |
Count: 9 (4 intra-26.8 fix narration, 2 negation-of-old-design, 1 phase tags, 2 code-design)


### architecture/part-lifecycle.md  (from `notes-g6-arch.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 79-80 | "Blob publication is different; manifests remain small write-once metadata objects." | comparison, fine | keep |
| 129 | C10 cell: "A restart before that drop brings the part back on `MergeTree`; on `ReplicatedMergeTree` the part has no Keeper entry and startup detaches it as `ignored_<part>`." | current (rare path) | keep, but move to troubleshooting |
| 146-149 | "`MergeTree` does not rename the part to `delete_tmp_<name>` first, as it does on other disks, and it does not unlink ..." | comparison with other disks | keep (useful) |
| 162 | "The move is not atomic: a failure leaves the table split across both namespaces. Keep both sides as they are and escalate" | current | keep |
| 114 | "This table is the single best summary of the design's crash-safety story" | promotional/self-reference | delete |
| 72-78 | "The encoder refuses a bad or duplicate entry path (such as a `..` segment), which no writer builds (`LOGICAL_ERROR`) ..." | code internals | delete |
| 93-96 | "so a pool of size one degenerates to a correct serial run and can never deadlock. The contract is merge-nothing ..." | code design | delete |
Count: 2 (both minor: line 114 self-praise, line 93-96 design rationale); no PR numbers, no CAS-NNN. Crash ids C1-C11 are internal tags but used as row labels (fine as an ordinal in a table; they are referenced "C6 and C10" in line 115).


### architecture/replication.md  (from `notes-g6-arch.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 67 | "Matching by endpoint and prefix was tried and rejected — a minted pool uuid is the identity" | design history (also in v266) | delete (keep "pool uuid is the identity") |
| 68-69 | "The replication protocol version stays upstream's and never selects a relink" | design remark | delete |
| 118-120 | "During a rolling upgrade a sender that predates the pool-set advertise compares the whole `cas_pool_uuid` value with its own pool id, so a receiver whose policy holds several pools gets bytes from such a sender until it is upgraded" | 26.6-diff (26.6 senders; present in v266 doc) | move to migration page as a one-line 26.6 note |
| 115-116 | "A manifest of a newer format generation is not degraded to bytes today." | open limitation phrased as history ("today") | restate as limitation |
| 110-111 | "This is the behaviour a single-disk content-addressed policy always had, and a mixed policy shares it." | history ("always had") | delete |
| 97 | "A TTL rule is not ignored, it is deferred" | ok | keep |
| 136-138 | "common case for a local, same-process relink — keeps the source pinned ... by ordinary part-lifetime rules" | design detail | delete |
| 77 | "It makes one CAS-engine attempt and the confirm never repeats it. On a writable `Native` mount the SDK does not retry it either; in the emulated token modes the storage layer's ordinary retries still apply" | code detail | delete |
Count: 6 (1 version note, 2 design history, 1 "today", 2 code detail)


### architecture/backend.md  (from `notes-g6-arch.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 95-97 | "no third dialect exists in this backend yet — `IObjectStorage`'s Azure implementation does not currently wire up a `CAS` conditional path, so Azure is untested by the capability probe below, not merely a slower-verified third case" | roadmap/state, awkward | restate: "Azure is not supported" (state it in bucket-requirements) |
| 115-122 | "The one tolerated exception ... Two further gates run as the battery's opening steps, and one sits genuinely alongside it. The distinction matters: because the versioning check runs *inside* the battery, skipping the battery would skip it too, which is exactly why the third gate exists." | design rationale narrating a fix | delete rationale; list the gates |
| 146-152 | "On a store with content-derived ETags, a resent body that lands after GC deleted its incarnation brings that ETag back, and the pending exact-ETag delete then removes a live body." | design rationale for a fix | move to correctness or delete |
| 156-157 | "Ordinary non-CAS `copyObject` fallback behavior is unchanged." | change-narration | delete |
| 130-139 | "Decommissioning a pool member is the deliberate exception ... because the fail-closed tradeoff inverts there" | design rationale | keep one sentence |
| 40-46 | "**`TOKEN ⟹ CONTENT`** is the one contract item the capability probe cannot check" | id-or-tag (invariant tag) | restate as plain rule |
Count: 5 (1 roadmap, 2 fix rationale, 1 change note, 1 invariant tag)


### architecture/correctness.md  (from `notes-g6-arch.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 27 | "A model of the earlier, marker-based publication; see `CaBlobIntentProtocol.tla` below" | design history (superseded model) | delete row or drop sentence |
| 37 | "allowing adoption before the precommit closure is durable (the pre-fix order) dangles" | design history | delete "(the pre-fix order)"; row is about a fixed hazard |
| 41 | "A model of the earlier marker protocol, superseded by `CaBlobIntentProtocol.tla`: graduation read the marker and required `Condemned`..." | design history | delete the row |
| 42 | "a model of the earlier protocol, kept for the listing finding in the next column; the next row models the present protocol" | design history | delete or merge into 43 |
| 38 | "`GC` creates the intent before the body delete" etc. | current | keep if the table stays |
| 40 | "the requests of older members that land after they stopped" | 26.6-diff (migration tool model) | keep only if migration is documented; otherwise delete |
| 57-61 | "the historical resurrect-reupload orphan (found in a soak run ...) got a focused `TLA+` reproduction ... was then retired once a deterministic `gtest` (`CASGCLeak.ResurrectReplacedIncarnationReclaimed`) covered the same scenario" | design history | delete |
| 52-53 | "the dangling-manifest hazard and the condemned-body replacement orphan were both first observed live in `system.cas_log` during soak runs, before either got a focused model" | design history | delete |
| 62-64 | "A `LIST` that omitted two already-durable ref entries, caught live by an instrumented probe ... made `sab_scanistruth` a permanent, named counterexample" | design history (real production incident) | delete |
| 43 | "Two residuals are accepted: a recovery without the unclean-end rule leaves a window in which a late request deletes a blob the new writer serves, and a superseded writer whose lease check passes wrongly loses its own acknowledgement" | known limitation in a proof table | move to a "known limitations" section in operations or delete (see D) |
| 75 | "The implementation was built test-first (TDD)" | process history | delete |
| 28-36 | invariant tags `INV_NO_DANGLE`, `INV_NO_LOSS`, `INV_NO_RETURN`, `NoFalseSteal`, `NoOverDelete`, `sab_*` | id-or-tag | page-wide: design record |
Count: 11 (6 design history, 1 tag family, 1 process, 1 residuals, 2 version-ish)


### architecture/storage-layout.md  (from `notes-g6-arch.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 17 | "Format changes follow the [compatibility position](/antalya/cas#status). A new optional field is a plain key, and an old reader skips it." | design rule | keep, shorten to one sentence |
| 38 | "namespace creation, snapshot publication, generation 3 stamp" | id-or-tag (format generation; also 26.6-diff because 26.6 `_ckpt` is generation 1/2) | restate: "namespace creation, snapshot publication"; put gen-1/2 reading in migration |
| 43 | "`gc/maintenance_state` ... leak-only namespace-janitor cursor ... `future janitor`" | contradiction/roadmap: namespaces.md:205 says the janitor exists and runs | fix Writer cell to "GC" |
| 169-173 | "A generation 3 `_ckpt` holds two fields ... Bodies of generations 1 and 2 also carry `committed_through` and `last_epoch_seal`; they are read, never written." | 26.6-diff | move to migration page as 26.6 note |
| 98-99 | "Condensed from the authoritative traits table in `CasFormat.cpp` (`TRAITS`, asserted complete by `gtest_cas_text_format.cpp`)" | code reference | delete |
| 55 | "a leftover of a stopped process stays until deleted by hand" | current limitation | keep |
Count: 4 (2 generation notes, 1 roadmap/contradiction, 1 code ref)


### architecture/read-path.md  (from `notes-g6-arch.md`)

| line | quote | kind | verdict |
|---|---|---|---|
| 37-39 | "there is no on-disk random access, `seek`, or streaming requirement for their entry records" | design remark | delete |
| 68-73 | "deleting objects out of band, behind the collector's back, is outside that contract and is what `fsck` reports" | current policy | keep |
| 91-95 | "a diagnostic tool that deliberately performs a fresh cold recovery on each pass can therefore observe a **less** stale ref table than a live mounted read, which is intentional" | design remark | keep short |
Count: 0 true history; 1 design remark.


## Appendix B. Spot checks of reader findings

Each finding below was re-read on the page; all were confirmed unless noted.

| Page | Finding checked |
|---|---|
| `index.md`, `quick-start.md`, `configuration.md`, `part-lifecycle.md`, `backup.md` | Read in full by me |
| `architecture/garbage-collection.md` | Swapped anchors at `818`, `847`, `881`; "18 phases" at `31`. Confirmed; the anchors keep 26.6 numbering (v266 `garbage-collection.md:583`) |
| `architecture/design-history.md` | Dated row `46` |
| `roadmap.md` | "passed on an earlier build" `50`; "a project this deep in adversarial verification" `13` |
| `operations/debugging.md` | 26.6 refusal text `654`; "do not occur" `742`; "the three system tables" `12` |
| `operations/troubleshooting.md` | Broken anchor `208` (target is `tuning.md#compact-parts`); test stand `374`; row `24` is 441 words (reader said about 700: corrected) |
| `operations/monitoring.md` | "Replaces `CASGCPendingReclaim`" `393`; `{#five-checks}` followed by checks 1 and 2 (`17-35`) |
| `operations/health.md` | "today" `333`; four bad states A-D against "three" in the description |
| `utils/cas-monitoring/README.md` | Test provenance `145` |
| `operations/migration.md` | PR link `168-170`; "In 26.8, `system.cas_mounts`" `513` (26.6 has `cas_mounts`: v266 `cas_mounts.md` has `lifecycle_reason`, `wedged_namespace_count`); "one at a time" `178` against "Stop every server" `241` |
| `bucket-requirements.md` | Dated GCS test status `251` |
| `bucket-layout.md` | "Temporary files of older builds" `63` |
| `tuning.md` | Pin note `113` |
| `architecture/mounts-and-leases.md` | "Page 4 of 4" `10`; 26.6.4 tombstone `69`; "deliberately paranoid" `245` |
| `architecture/manifests-and-refs.md` | `K0` cut narration `100` |
| `architecture/blob-protocol.md` | "gets the most reviewer attention" `181`; "worth flagging" `265` |
| `architecture/namespaces.md` | Compile-error remark `32` |
| `architecture/replication.md` | "Matching by endpoint and prefix was tried and rejected" `67` |
| `architecture/backend.md` | "no third dialect exists in this backend yet" `95` |
| `architecture/correctness.md` | "built test-first (TDD)" `75` |
| `architecture/storage-layout.md` | "future janitor" `43`; 3-column header with 4 separators `100-102` |
| `architecture/read-path.md` | In-flight section duplicates `part-lifecycle.md:169-173` (checked against my full read of part-lifecycle) |
| `architecture/index.md` | Invariant row `81`; "The bet" `20-21` |
| `cas_log.md` | "Despite the name" `198` |
| `cas_gc_log.md` | Old table renamed note `21` |
| `cas_gc.md` | 20 columns in one bullet `63` |
| `cas_disks.md`, `cas_pool_members.md` | Mixed-version notes `71`, `66` |
| 26.6 names | `cas_gc_read_concurrency` and unprefixed keys are in the 26.6 docs; `CASGCPendingReclaim` is not; `max_remote_write_network_bandwidth` is not (so `configuration.md:636` "After an upgrade ... starts to pace" is a 26.6 difference: move to the upgrade page) |

Not checked: `/antalya/metrics-and-events` and `/sql-reference/statements/system` anchors (outside the snapshot); `utils/cas-monitoring/alert-scenarios/README.md`; whether 26.6 wrote the temporary files `bucket-layout.md:63-77` describes.
