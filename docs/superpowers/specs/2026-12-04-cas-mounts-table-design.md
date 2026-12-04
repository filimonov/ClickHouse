# `system.cas_mounts`: mount slots of the pool, and the state of the local disk: design

Status: draft for review. Not approved.

`system.cas_mounts` keeps one job: the mount slots of a pool, one row per slot, read from the store. The state
of this server's own CAS disk moves to a new table `system.cas_disks`, read from memory. Names and types follow
`system.cas_log`, `system.cas_gc_log` and `system.cas_gc`. The GC columns leave: `system.cas_gc` has them.

Code: `src/Storages/System/StorageSystemContentAddressedMounts.cpp` (branch `work/antalya-26.8/cas-observability`).
`CAS/` is `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.

## What is wrong today {#problems}

1. **Two things in one table.** A row is a mount slot of the pool, listed from the store (`Cas::listMounts`, one
   `LIST` and one `GET` per slot). Eleven of its 24 columns describe something else: this server's disk
   (`lifecycle*`, `renewal_*`, `wedged_namespace_count`) and this server's GC (`is_leader`, `pending_reclaim`,
   `last_success_age_seconds`).
2. **Local facts on foreign rows.** `lifecycle*` is copied onto every row of the disk, also onto rows of other
   servers' slots, where it reads as their state. The GC and renewal columns are `NULL` there.
3. **A made-up row.** When the disk is not mounted, the pool is gone, or the listing fails, the table writes one
   row with zeros in the lease columns so that the disk stays visible. A reader cannot tell it from a slot.
4. **"Is my disk healthy" needs the store.** The question an operator asks when the store is slow or down is
   answered by a table that lists the store.
5. **Names and types** differ from the other CAS tables: `disk` (elsewhere `disk_name`); `state`, `lifecycle`,
   `lifecycle_reason` are lower-case strings (elsewhere `Enum8` in PascalCase); flags without `is_`
   (`gc_fenced`, `renewal_in_progress`, `retirement_verified`); times as `started_at`, `expires_at`,
   `lifecycle_since` (elsewhere `*_time`); `renewal_sequence` (`renewal_sequence_number` in `cas_log`); an age
   in seconds (`last_success_age_seconds`) where `system.cas_gc` has `last_success_time`.
6. **GC columns are duplicates** since `system.cas_gc` exists (`is_leader`, `last_success_time`).

## Approaches {#approaches}

| | What | For | Against |
|---|---|---|---|
| A | One table, renamed and retyped; GC columns removed; local columns `NULL` on foreign rows; the made-up row stays | smallest change; one place to look | problems 1, 3 and 4 stay |
| **B (proposed)** | `system.cas_mounts` = slots only; new `system.cas_disks` = one row per CAS disk from memory | each table has one meaning and one source; the health question needs no store; no made-up row | one more system table; readers of the moved columns change twice (name and table) |
| C | Local columns move into `system.cas_gc` | no new table | that table is about GC; a disk with GC disabled still has a lease and a lifecycle |

B is proposed. The owner decides between A and B.

## `system.cas_mounts` {#cas-mounts}

One row per mount slot of the pool of each mounted CAS disk. Reading it lists the store.

| Column | Type | Meaning | Was |
|---|---|---|---|
| `disk_name` | `LowCardinality(String)` | the CAS disk whose pool was listed | `disk` |
| `server_root_id` | `String` | the slot: a server root in the pool | same |
| `is_local` | `UInt8` | 1 for the slot of this server | new; today readers compare with a setting |
| `state` | `Enum8('Live' = 1, 'Expired' = 2, 'Terminated' = 3, 'Fenced' = 4, 'Retired' = 5, 'Corrupt' = 6)` | state of the slot as the lease body and the pool's member list say | lower-case `String` |
| `server_uuid` | `UUID` | the server incarnation that holds the lease | same |
| `hostname` | `String` | from the lease body | same |
| `process_id` | `UInt64` | from the lease body | same |
| `writer_epoch` | `UInt64` | writer epoch of the incarnation | same |
| `renewal_sequence_number` | `UInt64` | number of the last committed renewal | `renewal_sequence` |
| `lease_start_time` | `DateTime64(3)` | when the lease started | `started_at` |
| `lease_expiration_time` | `DateTime64(3)` | when the lease expires unless renewed | `expires_at` |
| `min_active_build_sequence_number` | `Nullable(UInt64)` | oldest build in flight; `NULL` when the mount has said farewell | `min_active_build_sequence`, with `UINT64_MAX` as the farewell mark |
| `is_fenced_by_gc` | `UInt8` | GC fenced the slot; final | `gc_fenced` |
| `is_retirement_verified` | `UInt8` | a removal of the member verified its retirement | `retirement_verified` |

- A disk that is not mounted, or whose pool is gone, has no rows here. `system.cas_disks` shows it.
- A listing that fails makes the query fail with the store's error and the disk's name. No partial answer, no
  made-up row. A reader who wants the other disks filters by `disk_name`; the storage lists only the disks the
  filter keeps.
- Clocks: `state` `Expired` is judged with this server's clock and half the lease time as margin, as today.

## `system.cas_disks` {#cas-disks}

One row per CAS disk of this server, in every state. Reading it does no store I/O and takes no lock that a
store request holds.

| Column | Type | Meaning | Was in `cas_mounts` |
|---|---|---|---|
| `disk_name` | `LowCardinality(String)` | | `disk` |
| `pool_id` | `String` | identity of the pool this disk is mounted on; empty when unknown | not shown (`CasLifecycleSnapshot::pool_id`) |
| `server_root_id` | `String` | this server's root in the pool | on the local row |
| `state` | `Enum8`, the values of today's `lifecycle` in PascalCase | whether the disk serves requests | `lifecycle` |
| `state_reason` | `Enum8`, the values of today's `lifecycle_reason` in PascalCase, `None` = 0 | why not `Live` | `lifecycle_reason` |
| `state_detail` | `String` | the full text of the cause | `lifecycle_detail` |
| `state_change_time` | `Nullable(DateTime)` | when the disk left `Live`; `NULL` while `Live` | `lifecycle_since` |
| `writer_epoch` | `Nullable(UInt64)` | this incarnation's writer epoch; `NULL` when not mounted | on the local row |
| `lease_expiration_time` | `Nullable(DateTime64(3))` | the expiry this server last committed | on the local row, from the store |
| `is_lease_renewal_in_progress` | `UInt8` | a renewal is running | `renewal_in_progress` |
| `lease_renewal_attempts` | `UInt64` | conditional writes sent by the current renewal, or by the last one | `renewal_attempts` |
| `last_lease_renewal_error` | `String` | the last failed request of that renewal; empty when none | `last_renewal_error` |
| `wedged_namespaces` | `UInt64` | namespaces whose ref appends are stopped | `wedged_namespace_count` |

- The exact value lists of `state` and `state_reason` are taken from the code (`CAS/ContentAddressedMetadataStorage.cpp`,
  `lifecycleSnapshot`; `PoolLifecycle`) and fixed by a golden test.
- A column whose value is not in memory today without a store request is left out and reported
  (`lease_expiration_time` and `wedged_namespaces` are the two to check: `GcHealth` says the wedged count is
  "queried directly from the store").

## Columns that leave {#removed}

| Column | Where the fact is now |
|---|---|
| `is_leader` | `system.cas_gc.is_leader` |
| `last_success_age_seconds` | `system.cas_gc.last_success_time` |
| `pending_reclaim` | no equal column: it is this process's count of condemned minus deleted since start. `system.cas_gc_log.blobs_pending_delete` gives the pool's figure per round; the live figure comes with the pool statistics |

`gcHealth` loses its last reader in system tables; whether it stays for other callers is checked in the plan.

## Consistency with the other tables {#consistency}

| Fact | Name everywhere |
|---|---|
| the disk | `disk_name` |
| a server's root in the pool | `server_root_id` |
| writer epoch | `writer_epoch` (`holder_writer_epoch` in `cas_log` is the other party's) |
| renewal number | `renewal_sequence_number` |
| a point in time | `*_time` |
| a flag | `is_*` |
| a state | `Enum8`, PascalCase |
| slot states | the words of `cas_log` reason codes for the same condition: `HolderFenced` and `Fenced`, `HolderRetired` and `Retired` |

## Compatibility {#compatibility}

The table is a system table of a feature not yet released as stable; names change at once, with no aliases.
Readers to move: 45 files in the code worktree (13 under `tests/`), 10 files under `utils/ca-soak` and
`utils/cas-yardstick` of the tooling worktree, and the regression suite's CAS checks.

## Out of scope {#non-goals}

- New facts that need a store request or new state.
- Pool statistics.
- Changes to the lease protocol, the fence or the renewal.

## Open points for review {#open}

1. A or B.
2. A failed listing fails the query (proposed) or skips the disk with a warning (today: logs and writes the
   made-up row).
3. `system.cas_disks` as the name: it lists only CAS disks; `system.disks` exists for all disks.
4. Whether `is_local` is worth a column.

## Changes after review {#after-review}

Review: `tmp/gc-bastille/review/observability/sol_mounts.findings.txt` (sol, APPROVE WITH CHANGES; 5 MAJOR,
5 MINOR). It confirmed that all 24 columns of today are kept, moved or removed, and answered the open points:
B; a failed listing fails the query; the name `system.cas_disks` stays (precedent: `system.replicas` next to
`system.tables`); `is_local` stays. This section overrides the text above where they differ.

### Corrections of claims {#r-claims}

- A read of `cas_mounts` does a paginated `LIST`, one `GET` per slot and one more `GET` of the owner object for a
  terminated or fenced slot.
- The made-up row can be told from a slot: its `state` is empty. It is still removed.
- `started_at` is refreshed by each renewal: the column is `lease_renewal_time` ("when the lease was last
  written"), not a start of the mount.
- The sequence number also grows when GC fences the slot: `renewal_sequence_number` is "number of the last write
  of the lease", not "of the last renewal".
- A fence is final for the incarnation, not for the slot: a new incarnation can claim it.
- `min_active_build_sequence_number` of a mount without a build in flight is the number its next build will get.
- A corrupt slot has zeros in the lease columns. An owner without a mount object has no row.

### `system.cas_disks`, corrected {#r-disks}

| Column | Type | Note |
|---|---|---|
| `disk_name` | `LowCardinality(String)` | |
| `pool_id` | `String` | last known; kept after shutdown |
| `server_root_id` | `String` | |
| `state` | `Enum8('Live' = 1, 'NotLive' = 2, 'IdentityLost' = 3, 'Vanished' = 4, 'Constructing' = 5, 'Shutdown' = 6)` | the six values `lifecycleSnapshot` returns today (`CAS/ContentAddressedMetadataStorage.cpp:128`, `:481`); the defensive `unknown` of an invalid internal value becomes an exception |
| `reason_code` | `Enum8('None' = 0, 'LeaseExpired' = 1, 'Replaced' = 2, 'Forgotten' = 3)` | was `state_reason`; the name of `cas_log` |
| `error` | `String` | was `state_detail`; the full text of the cause |
| `non_live_start_time` | `Nullable(DateTime)` | when the current non-live condition began (as `readonly_start_time` of `system.replicas`); `NULL` while `Live` |
| `writer_epoch` | `Nullable(UInt64)` | of the writable incarnation (`liveWriterEpoch`); `NULL` when there is none, also on a read-only open |
| `is_renewal_in_progress` | `UInt8` | |
| `renewal_attempts` | `UInt64` | |
| `last_renewal_error` | `String` | |
| `namespaces_wedged` | `UInt64` | read from the pool's ref ledger, which counts under short locks without store I/O; independent of GC, so a disk with GC disabled has it |

- **`lease_expiration_time` is left out of `cas_disks`.** The value is in memory but has no safe concurrent
  snapshot (it changes outside the driver's mutex after requests, `CAS/Pool/CasServerRoot.cpp:2116`). Publishing
  one is a change in the lease code, which is out of scope. `cas_mounts` shows the committed expiry.
- **One non-gated snapshot call** on the metadata storage gives the whole row; `store` refuses terminal pools and
  is not used. No lock that is held across a store request.
- **More local facts exist** (fence generation and remaining lease budget, renewal-driver state, requested and
  handled remount generations, a pending terminal or forget intent, the last unclean epoch, the expected owner
  life). They are not added here: each needs its own reading of the lock rules of the mount runtime. Listed so the
  omission is a decision; candidates for a later change if an incident needs them.

### `system.cas_mounts`, corrected {#r-mounts}

- `lease_start_time` becomes `lease_renewal_time`; descriptions as in "Corrections of claims".
- **Filter pushdown is part of the change.** Today `read` ignores the query and lists every disk. The storage
  becomes an `IStorageSystemOneBlock` that exposes `disk_name` for filtering and lists only the disks the filter
  keeps (precedent: `src/Storages/System/StorageSystemReplicationQueue.cpp:118`). Then "a failed listing fails the
  query" does not make one unreachable pool hide the others from a reader who filters.
- `is_local` is equality of the root id with this server's for that disk; it does not prove that the stored lease
  belongs to this process incarnation (`server_uuid` and `writer_epoch` do).

### `pending_reclaim` {#r-pending}

No SQL column replaces it: it is a signed count kept by the scheduler of this process since start
(`CAS/Gc/CasGcScheduler.cpp:374`), and `cas_gc_log.blobs_pending_delete` counts confirmed deletion intents, another
thing. Decision: it moves to `system.cas_gc` as `blobs_pending_delete_estimate` with that definition in the
comment, until the pool statistics give the real figure. `gcHealth` stays: the asynchronous metrics
(`src/Interpreters/ServerAsynchronousMetrics.cpp:407`) and unit tests read it.

### Names {#r-names}

- Renewal family without the `lease_` prefix, as in `cas_log`: `is_renewal_in_progress`, `renewal_attempts`,
  `last_renewal_error`, `renewal_sequence_number`.
- Types differ between the CAS tables today on purpose in one place only: the logs use `LowCardinality(String)`
  for `hostname`, `disk_name` and `server_root_id`. The two tables here and `system.cas_gc` use
  `LowCardinality(String)` for `disk_name` and `String` for the rest; `system.cas_gc.disk_name` is changed to
  match.
- PascalCase `Enum8` for states is a choice of the CAS tables; general system tables use strings.

### Readers to move {#r-readers}

- Stateless: `05010_cas_mounts_gc_health`, `05484_cas_mounts_gc_success_age_null`, `05487_cas_mounts_server_uuid`
  and the others that name the table; the first two read the GC columns and move to `system.cas_gc`.
- Integration: `test_cas_drop_pool_member`; `test_cas_mount_renewal_retry` polls health during a store outage and
  moves to `cas_disks`.
- Docs: `cas_mounts.md`, the debugging, monitoring, quick-start, migration, troubleshooting and
  mounts-and-leases pages.
- Error messages in the code that send the user to removed columns (`CAS/Pool/CasPool.cpp:932`).
- Tooling worktree: 10 files under `utils/ca-soak` and `utils/cas-yardstick`.

## Changes after the second review {#after-review-2}

Review: `tmp/gc-bastille/review/observability/astra_mounts.findings.txt` (astra, APPROVE WITH CHANGES; it judged the
tables as an operator's contract). This section overrides everything above where they differ.

### What an operator asks {#r2-questions}

| Question | Answer |
|---|---|
| Is my disk writable, and why not? | `cas_disks`: `state`, `reason_code`, `state_detail`, `is_read_only`, `namespaces_wedged`, the renewal columns |
| Who else is mounted on this pool? | `cas_mounts` filtered by `disk_name`: `server_root_id`, `hostname`, `process_id`, `state`; `pool_id` tells pools apart across servers |
| Is a dead server's slot holding GC back? | `cas_mounts`: `state`, `build_sequence_watermark`, `is_fenced`, `is_retirement_verified` show the candidates. Proof that a slot holds GC back now is in `system.cas_gc_log` (`CheckMountLeases` phase), not here |
| When do my writes stop? | `cas_disks.write_admission_remaining_milliseconds` (local, works during a store outage). `cas_mounts.lease_expiration_time` is the stored wall-clock expiry |
| Was I fenced, and by whom? | `cas_mounts.is_fenced` for this incarnation's `writer_epoch`; who did it: `MountFence` and `MountRemount` rows of `system.cas_log` |

### Columns {#r2-columns}

- `cas_mounts.is_fenced_by_gc` becomes **`is_fenced`**: the same stored flag is written when a server abandons its
  own claim (`fenceOwnClaim`, `CAS/Pool/CasServerRoot.cpp:1173`). `Fenced` means "durably revoked"; `Retired` means
  "the member was removed from the pool by a command". Neither names an actor.
- `cas_mounts` gets **`pool_id`**, so rows from several servers can be grouped without a join.
- `cas_mounts.min_active_build_sequence_number` becomes **`build_sequence_watermark`**: with no build in flight it
  is the number of the next build.
- `cas_mounts.lease_renewal_time`: "time the writer stamped at its claim, renewal or farewell"; a fence write
  keeps it.
- `cas_disks.error` goes back to **`state_detail`**: the text also describes intended states (a forgotten pool).
- `cas_disks` gets **`is_read_only`** (`UInt8`): the disk was opened without a writable incarnation; `Live` alone
  does not say writes are possible.
- `cas_disks` gets two local facts, each only if a safe snapshot exists without a change to the lease code (an
  atomic, or a value already under the renewal progress lock); otherwise it is left out and reported:
  **`write_admission_remaining_milliseconds`** (`Nullable(UInt64)`: how long this server will still admit writes
  without a committed renewal) and **`renewal_state`** (`Enum8`: the driver's own states, for example idle,
  renewing, parked, recovering, stopped; exact list from the code).
- `renewal_attempts` is 0 and `last_renewal_error` is empty before the first renewal.
- **`blobs_pending_delete_estimate` is not added.** The scheduler's balance of condemned minus deleted can be
  negative after a leadership change and has no fixed relation to the pool's backlog. The SQL column
  `pending_reclaim` is dropped; the asynchronous metric that reads `gcHealth` is not touched here. Docs that
  recommend it as a backlog figure are corrected to point at `system.cas_gc_log.blobs_pending_delete`.

### States {#r2-states}

| `cas_disks.state` | Meaning | Was |
|---|---|---|
| `Live` | serves requests | `live` |
| `WritesPaused` | the mount lease has too little time left to admit a write; a renewal resumes writes, no remount needed | `not_live` |
| `IdentityLost` | another incarnation took the slot; a remount is required | `identity_lost` |
| `Vanished` | the pool is gone or belongs to someone else | `vanished` |
| `Constructing` | never successfully started, also after a failed startup | `constructing` |
| `Shutdown` | was started and is torn down now; not only at server shutdown | `shutdown` |

`reason_code`: `None` = 0, `InsufficientLeaseBudget` (was `lease_expired`: it also covers too little budget before
the expiry), `PoolReplaced`, `PoolForgotten` (`SYSTEM CAS FORGET` gives `Vanished` / `PoolForgotten`, not an
unmount). The labels match the words of `system.cas_log.reason_code` for the same causes; the numbers are this
table's own. `non_live_start_time` may be `NULL` also when the time is not known (no pool).

Enum values keep their numbers and only grow. Monitoring must accept a label it does not know: during an upgrade
servers of two versions answer.

### Failure of a listing {#r2-failure}

Kept: a failed listing fails the query (precedents: `system.zookeeper`, `system.remote_data_paths`; a per-row
error cannot stand for a failed `LIST` without a made-up row). The docs page gives the monitoring recipe: read
`system.cas_disks` for all disks at once, and `system.cas_mounts` one disk per query, treating an exception as
"this pool could not be listed".

### More readers {#r2-readers}

Besides the list above: the configuration, garbage-collection architecture and roadmap pages and the reference
pages of `cas_log` and `cas_gc_log` (their advice to join on `server_root_id` alone needs `pool_id` or
`disk_name`); exception texts that send the user to this table: `CAS/Pool/CasMountRuntime.cpp:158`,
`CAS/Pool/CasPartWriteTxn.cpp:398`, `CAS/Pool/CasServerRoot.cpp:685`, `:692`. Lower-case state predicates and
recorded example output in docs and tests change too, not only column names.
