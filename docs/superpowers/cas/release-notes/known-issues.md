# CAS known issues for release notes {#cas-known-issues}

Statements that work on an ordinary disk and fail or behave differently on a CAS disk. Each entry gives what a user sees and what to do. Source text for release notes; not part of the user documentation.

Checked on `a8e14e69ce1a` (`antalya-26.8` at `b2454e80ad52` plus https://github.com/Altinity/ClickHouse/pull/3170), local object storage. Statements and outputs: `docs/superpowers/cas/reports/2026-12-19-known-issues/REPORT.md`. Platform limits (object stores, `encrypted` disks) are in `docs/en/antalya/cas/roadmap.md`, section "Known limitations".

| Issue | What you see | Workaround |
|---|---|---|
| [Persistent `Join` and `Set` tables](#join-set) | `INSERT` fails with `NOT_IMPLEMENTED`; rows are gone after a restart | Keep the table on another disk |
| [`always_use_copy_instead_of_hardlinks`](#copy-instead-of-hardlinks) | A mutation never finishes | `RESET SETTING` |
| [Repeated `FREEZE WITH NAME`](#repeated-freeze) | The second freeze succeeds and mixes files | A new name for each freeze |
| [`Ordinary` databases](#ordinary-databases) | Several statements fail | Use an `Atomic` database |
| [Memory per part with a projection](#projection-memory) | Higher server memory on wide tables with many parts | Let merges run; restart |
| [`use_reader_executor`](#reader-executor) | The setting has no effect | None needed |
| [Object store outage](#store-outage) | Writes and some queries fail with code 210 until the disk remounts | Retry after the store is back |
| [Retrying a failed `INSERT`](#insert-retry) | An `INSERT` that returned an error may have committed | Check before retrying |
| [One-way pool upgrade](#one-way-upgrade) | An older release cannot open a migrated pool | Copy the pool before migrating |
| [Delayed space reclamation](#delayed-reclamation) | Dropped data stays in the store until garbage collection removes it | Watch garbage collection health |
| [More requests than a plain `S3` disk](#request-cost) | Higher request count; every replica merges and uploads | Fetch merged parts instead |
| [Configuration](#configuration) | Reload does not apply settings; a wrong prefix creates an empty pool; a pool that fails to open stops startup | Restart; check the prefix |
| [Cold start](#cold-start) | Slow first open of a table; slow `system.remote_data_paths` | None |

## Persistent `Join` and `Set` tables {#join-set}

An `INSERT` into a `Join` or `Set` table with `persistent = 1` on a CAS disk fails:

```text
Code: 48. DB::Exception: Autocommit writes are not supported for content part files on a content-addressed disk. (NOT_IMPLEMENTED)
```

The rows of the failed `INSERT` stay visible until the server restarts, then the table is empty. Keep such tables on a disk that is not CAS. `Log`, `TinyLog` and `StripeLog` tables work on a CAS disk.

## `always_use_copy_instead_of_hardlinks` {#copy-instead-of-hardlinks}

`CREATE TABLE` and `ALTER TABLE ... MODIFY SETTING` accept `always_use_copy_instead_of_hardlinks = 1` for a table on a CAS disk. A later mutation then never finishes. `system.mutations` shows `is_done = 0` and a `latest_fail_reason` with `NOT_IMPLEMENTED`; with `mutations_sync = 2` the client gets code 341 (`UNFINISHED`).

Reset the setting. The stuck mutation then completes by itself:

```sql
ALTER TABLE db.t RESET SETTING always_use_copy_instead_of_hardlinks;
```

`ATTACH PARTITION FROM` and `REPLACE PARTITION` work with the setting.

## Repeated `FREEZE WITH NAME` {#repeated-freeze}

On an ordinary disk a second `ALTER TABLE ... FREEZE WITH NAME 'x'` fails with `DIRECTORY_ALREADY_EXISTS` when the snapshot already holds the part. On a CAS disk it succeeds. If a part with the same name holds other files by then, the snapshot of that part lists the files of both versions.

Use a new name for every freeze.

## `Ordinary` databases {#ordinary-databases}

CAS is built for `Atomic` and `Replicated` databases. In a database with the deprecated `Ordinary` engine:

- A table named `detached` or `moving` cannot be created: `not a part file path ... (NOT_IMPLEMENTED)`.
- In a database named `detached` the first `INSERT` fails with an exception: `moveDirectory ... has an unsupported shape. (LOGICAL_ERROR)`.
- `CREATE TABLE` right after `DROP TABLE` of the same name fails for a few minutes, until garbage collection has processed the drop: `CAS write could not be committed (CAS namespace ... is Removing in the catalog ...). (NETWORK_ERROR)`. Retry later.
- `BACKUP` of a table fails: `BACKUP via temporary hard links is not supported on a CAS disk yet; use an Atomic database. (SUPPORT_IS_DISABLED)`.

None of this happens in an `Atomic` database, including one named `detached`.

## Memory per part with a projection {#projection-memory}

For a table with a projection, the server keeps the small metadata files of every part it wrote (statistics, serialization info, skip indexes) in memory for as long as the part exists: about 2.7 KB per column, more with skip indexes. Parts loaded at startup do not cost this.

It is a few megabytes for most tables. It grows to gigabytes only for a wide table (100 columns or more) that holds thousands of parts written since the last restart. Merges release the memory of the parts they replace; `DETACH TABLE` and `ATTACH TABLE`, or a restart, release all of it.

## `use_reader_executor` {#reader-executor}

The experimental setting `use_reader_executor` has no effect for tables on a CAS disk. Queries return the same results.

## Operational limits {#operational-limits}

The entries of this section come from backlog tasks and earlier runs. They were not run again on the build named at the top.

### Object store outage {#store-outage}

A server may write to a pool only while it holds the mount lease. It renews the lease every `cas_mount_renew_period_ms` (10 s) and loses it when no renewal lands within `cas_mount_lease_ttl_ms` (40 s). Until the disk remounts by itself, an `INSERT`, a mutation wait or a replica fetch fails with:

```text
Code: 210. DB::Exception: ... mount lease not held ... (NETWORK_ERROR)
```

Replicas can differ in `count()` during the outage and converge after it. Retry the statement once the store answers again. A saturated store has the same effect as an outage. (CAS-185, CAS-405)

### Retrying a failed `INSERT` {#insert-retry}

When the store does not answer the commit request, the `INSERT` returns an error although the commit may have landed. A blind retry can then duplicate rows. With `non_replicated_deduplication_window` set, the opposite can happen: the retry is answered as a duplicate although no part was written. Check the data before retrying. Found by code reading; needs a store fault and is not reproduced. (CAS-393, CAS-113, CAS-177, CAS-417)

### One-way pool upgrade {#one-way-upgrade}

`clickhouse-disks cas-migrate-pool` raises the pool's reader generation. From that step a server of the older release refuses the pool, even when the rest of the upgrade fails. `system.cas_mounts` does not show the generation. Copy the pool before migrating if a way back is needed. (CAS-518, CAS-410)

### Delayed space reclamation {#delayed-reclamation}

`DROP TABLE`, `DROP PARTITION` and merges do not free space in the store at once: garbage collection removes unreferenced objects in later rounds. Under heavy `CREATE TABLE` and `DROP TABLE` load on a shared pool, rounds can abort and garbage accumulates: one 31-minute run with 16 such threads per server aborted 12 of 13 rounds. (CAS-29, CAS-463, CAS-501)

### More requests than a plain `S3` disk {#request-cost}

The same workload issues more object-store requests on a CAS disk than on a plain `S3` disk. Every replica also runs each merge itself and uploads the result, although the pool stores it once. `always_fetch_merged_part` or `execute_merges_on_single_replica_time_threshold` makes the other replicas fetch. (CAS-321, CAS-103)

### Configuration {#configuration}

- `SYSTEM RELOAD CONFIG` does not apply changed CAS disk settings; restart the server. (CAS-66)
- A writable CAS disk pointed at an empty location creates a new pool there. A mistyped prefix therefore shows empty tables instead of an error. (CAS-295)
- A CAS pool that cannot be opened at startup, for example during a store outage, stops the whole server. (CAS-149.1)

### Cold start {#cold-start}

- The first open of a table after a server start reads its reference log one object at a time, so tables with a long log open slowly. (CAS-618)
- `SELECT ... FROM system.remote_data_paths` walks the whole pool and can run for minutes on a large one.

## Limits described in the documentation {#documented-limits}

- Status: CAS is experimental. Settings, `SYSTEM CAS` statements, system tables and metric names can change between releases. See `docs/en/antalya/cas/roadmap.md`.
- Object stores: Azure Blob Storage is not supported. Other `S3`-compatible stores must pass the capability probe at mount. Bucket versioning must never have been enabled. See `roadmap.md`, "Known limitations", and `bucket-requirements.md`.
- `encrypted` disk over a CAS disk: refused when the configuration loads (`Encrypted disk cannot wrap a content-addressed disk`). Use encryption on the object store side.
- `BACKUP` and `RESTORE`: deduplication is not kept in a backup, a CAS disk cannot be a backup destination, and copies inside the store work only for an `S3(...)` destination on the same endpoint. Full list in `docs/en/antalya/cas/operations/backup.md`, "Limitations".

## Not on this list {#not-listed}

- Temporary projection files left in a part's manifest (`CHECK TABLE` code 107 on `*.tmp_proj`): fixed by https://github.com/Altinity/ClickHouse/pull/3170. A release without that pull request must list it, with the advice to run `OPTIMIZE ... FINAL` before `CHECK TABLE` after the upgrade.
- Not confirmed by a run, because it needs a fault in the object store: a `DROP TABLE` that fails on every retry after a failed first attempt (CAS-544).
- Open decisions, not release-note material yet: CAS on local object storage is not meant for production; Ceph RGW mounts although its deletes are not atomic (CAS-514); concurrent reads of compact parts may exhaust local ports (CAS-75, not measured).
- Checked and not reproduced: a memory-limit error replaced by a network error (CAS-341, CAS-523); duplicate rows after a replica dies during `MOVE PARTITION` (CAS-253, 3 attempts).
