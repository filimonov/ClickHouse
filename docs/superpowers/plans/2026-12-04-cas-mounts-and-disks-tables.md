# `system.cas_mounts` and `system.cas_disks` implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `system.cas_mounts` lists only the mount slots of a pool; a new `system.cas_disks` shows the state of
this server's CAS disks from memory; both use the names and types of the other CAS tables.

**Architecture:** One non-gated, I/O-free snapshot call on the metadata storage feeds `system.cas_disks`. The
mounts table becomes an `IStorageSystemOneBlock` with a `disk_name` filter applied before any listing, and loses
the made-up row. No change to the lease, fence, renewal or remount code beyond reading values that already have a
safe snapshot.

**Tech stack:** C++, `IStorageSystemOneBlock`, gtest, stateless and integration tests.

**Spec:** `docs/superpowers/specs/2026-12-04-cas-mounts-table-design.md`. Its sections "Changes after review" and
"Changes after the second review" override the text above them, the second over the first. The column tables of
this plan are the result; where plan and spec differ, the spec's last section wins and the difference is reported.

Worktree: `/home/mfilimonov/workspace/ClickHouse/cas-pr1`, branch `work/antalya-26.8/cas-observability`. `CAS/` is
`src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.

## Global constraints {#constraints}

- **The lease code is read, not changed.** A value is shown only if it has a safe concurrent snapshot today (an
  atomic, a value under the renewal progress lock, a member of the lifecycle snapshot). A value without one is
  left out and reported; no new lock, no new atomic in the renewal driver, no store request.
- **Reading `system.cas_disks` does no store I/O** and takes no lock held across a store request. It works in
  every state of the disk: never mounted, failed startup, live, writes paused, identity lost, vanished, shut down.
- **Reading `system.cas_mounts` lists only the disks the `disk_name` filter keeps**; a failed listing fails the
  query with the store's error and the disk's name; disappearance of one slot between `LIST` and `GET` is not a
  failure (as today).
- Enum values have explicit numbers fixed by a golden test.
- Allman braces; no `sleep`; comments only for a non-obvious reason; unit-test names start with `CAS`.
- Gates: `CAS*` in `build` and `build_asan` (filter exactly `CAS*`), Fast-test compile in `build_fast`; `ninja`
  without `-j`; logs in the build directory; one build at a time.
- Commits: exact files; trailers by hand, no `-s`: `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>`
  then `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. No push.
- Docs: new pages carry frontmatter; every header has an explicit `{#anchor}`.

## Columns {#columns}

`system.cas_mounts`, one row per mount slot:

| Column | Type |
|---|---|
| `disk_name` | `LowCardinality(String)` |
| `pool_id` | `String` |
| `server_root_id` | `String` |
| `is_local` | `UInt8` |
| `state` | `Enum8('Live' = 1, 'Expired' = 2, 'Terminated' = 3, 'Fenced' = 4, 'Retired' = 5, 'Corrupt' = 6)` |
| `server_uuid` | `UUID` |
| `hostname` | `String` |
| `process_id` | `UInt64` |
| `writer_epoch` | `UInt64` |
| `renewal_sequence_number` | `UInt64` |
| `lease_renewal_time` | `DateTime64(3)` |
| `lease_expiration_time` | `DateTime64(3)` |
| `build_sequence_watermark` | `Nullable(UInt64)` |
| `is_fenced` | `UInt8` |
| `is_retirement_verified` | `UInt8` |

`system.cas_disks`, one row per CAS disk:

| Column | Type |
|---|---|
| `disk_name` | `LowCardinality(String)` |
| `pool_id` | `String` |
| `server_root_id` | `String` |
| `state` | `Enum8('Live' = 1, 'WritesPaused' = 2, 'IdentityLost' = 3, 'Vanished' = 4, 'Constructing' = 5, 'Shutdown' = 6)` |
| `reason_code` | `Enum8('None' = 0, 'InsufficientLeaseBudget' = 1, 'PoolReplaced' = 2, 'PoolForgotten' = 3)` |
| `state_detail` | `String` |
| `non_live_start_time` | `Nullable(DateTime)` |
| `is_read_only` | `UInt8` |
| `writer_epoch` | `Nullable(UInt64)` |
| `write_admission_remaining_milliseconds` | `Nullable(UInt64)`, only if a safe snapshot exists |
| `renewal_state` | `Enum8`, the driver's states, only if a safe snapshot exists |
| `is_renewal_in_progress` | `UInt8` |
| `renewal_attempts` | `UInt64` |
| `last_renewal_error` | `String` |
| `namespaces_wedged` | `UInt64` |

Removed from SQL: `is_leader` and `last_success_age_seconds` (in `system.cas_gc`), `pending_reclaim` (no
substitute). `gcHealth` and the asynchronous metrics that read it stay.

## Review focus {#review-focus}

1. A disk whose startup failed or that was never mounted: one row in `cas_disks`, no exception, no rows in
   `cas_mounts`.
2. A reader of `cas_disks` while the store is unreachable and a renewal is stuck in a request: returns at once.
3. `SELECT ... FROM system.cas_mounts WHERE disk_name = 'a'` with pool `b` unreachable: succeeds; without the
   filter: fails naming disk `b`.
4. The local row: `is_local` 1 exactly on the slot whose `server_root_id` equals this server's for that disk; a
   read-only open has `is_read_only` 1 and `writer_epoch` `NULL` in `cas_disks`.
5. Every lower-case state predicate in tests, docs and exception texts (`state = 'live'`, `lifecycle = ...`):
   none left.

## Tasks {#tasks}

### Task 1: the snapshot and `system.cas_disks` {#task-1}

**Files:**
- Create: `src/Storages/System/StorageSystemCasDisks.{h,cpp}`, `docs/en/operations/system-tables/cas_disks.md`,
  `src/Disks/tests/gtest_cas_disks_table.cpp`
- Modify: `CAS/ContentAddressedMetadataStorage.{h,cpp}` (the snapshot), `CAS/Pool/CasPool.h` and
  `CAS/Pool/CasMountRuntime.*` only for accessors of values that already have a safe snapshot,
  `src/Storages/System/attachSystemTables.cpp`

**Interfaces:**
- Produces: `struct CasDiskSnapshot` (typed fields of the table: enums, not strings) and
  `CasDiskSnapshot ContentAddressedMetadataStorage::diskSnapshot() const`, non-gated and I/O-free;
  `CasLifecycleSnapshot` stays for its other callers or is replaced by it if this is its only reader.

- [ ] Tests first: golden column list and enum numbers; one test per state (never mounted, failed startup, live,
  writes paused, identity lost, vanished by replace, vanished by forget, shut down) asserting `state`,
  `reason_code`, `non_live_start_time` nullness; read-only open: `is_read_only` 1, `writer_epoch` `NULL`; a
  wedged namespace is counted with GC disabled; a snapshot taken while a renewal request is held by a hook
  returns without waiting (bounded wait in the test) and shows `is_renewal_in_progress` 1; the defensive
  "unknown" lifecycle is an exception.
- [ ] Implement. For `write_admission_remaining_milliseconds` and `renewal_state`: establish from the code whether
  a safe snapshot exists (name the member, its lock or atomic, file:line); add the column if yes, leave it out and
  report if no.
- [ ] Gates in `build`. Commit: `Add system.cas_disks with the local state of CAS disks`.

### Task 2: `system.cas_mounts` as slots only {#task-2}

**Files:** `src/Storages/System/StorageSystemContentAddressedMounts.{h,cpp}`, `CAS/Pool/CasServerRoot.{h,cpp}`
(`MountInfo::state` becomes an enum), the gtests of the mounts table and of `listMounts`.

- [ ] Tests first: golden column list; each slot state from a fixture; farewell gives `build_sequence_watermark`
  `NULL`; `is_local`; `pool_id`; a disk that is not mounted contributes no row; the filter: a listing hook counts
  the disks listed for `WHERE disk_name = ...` (one) and for `WHERE disk_name IN (...)`; an unreachable pool fails
  the unfiltered read with the disk's name in the message and does not fail the read filtered to another disk; a
  slot that disappears between `LIST` and `GET` is skipped.
- [ ] Implement: `IStorageSystemOneBlock`, `getFilterSampleBlock` with `disk_name` (precedent
  `src/Storages/System/StorageSystemReplicationQueue.cpp`), no made-up row, no lifecycle, renewal or GC columns.
- [ ] Gates in `build`. Commit: `Make system.cas_mounts list only mount slots, typed and filterable`.

### Task 3: readers, messages, docs {#task-3}

- [ ] Every reader of the table and of the moved or removed columns in `src/`, `tests/`, `docs/`, `programs/`
  (untruncated search for `cas_mounts`, `lifecycle`, `gc_fenced`, `pending_reclaim`, `last_success_age_seconds`,
  `wedged_namespace_count`, `renewal_in_progress`, the lower-case state words in SQL). The stateless tests of GC
  health move to `system.cas_gc`; the outage polling of `test_cas_mount_renewal_retry` moves to `cas_disks`.
- [ ] Exception texts that send the user to the table (`CAS/Pool/CasPool.cpp`, `CasMountRuntime.cpp`,
  `CasPartWriteTxn.cpp`, `CasServerRoot.cpp`): name the right table and column.
- [ ] Docs: `cas_mounts.md` rewritten, new `cas_disks.md`, the pages the spec lists; the monitoring recipe; the
  five operator questions with their queries; `pending_reclaim` advice replaced.
- [ ] Readers under `utils/` of the tooling worktree: listed in the report, not edited.
- [ ] Stateless tests that read either table run in the CAS lane of the harness; the integration directories that
  read them run (`DOCKER_BASE_TAG=1864-amd64`); cloud tests are not run.
- [ ] Full gates: `build`, `build_asan`, `build_fast`. Commit: `Move readers to system.cas_disks and the typed
  system.cas_mounts`.
