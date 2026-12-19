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

## Not on this list {#not-listed}

- Temporary projection files left in a part's manifest (`CHECK TABLE` code 107 on `*.tmp_proj`): fixed by https://github.com/Altinity/ClickHouse/pull/3170. A release without that pull request must list it, with the advice to run `OPTIMIZE ... FINAL` before `CHECK TABLE` after the upgrade.
- Not confirmed by a run, because each needs a fault in the object store: an `INSERT` that reports an error after its commit landed, and a retry that then duplicates or skips rows (CAS-393, CAS-113, CAS-177, CAS-417); a `DROP TABLE` that fails on every retry after a failed first attempt (CAS-544).
- Checked and not reproduced: a memory-limit error replaced by a network error (CAS-341, CAS-523); duplicate rows after a replica dies during `MOVE PARTITION` (CAS-253, 3 attempts).
