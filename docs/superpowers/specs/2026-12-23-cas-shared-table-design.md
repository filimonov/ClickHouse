# Shared table on CAS: one part set for many servers {#shared-table}

Status: draft, not approved, no work started. Code read at `6402de001b92` (`antalya-26.8` line). Nothing was run and nothing is modelled yet.

Several servers use one table with one part set on one CAS root. The ref log on S3 is the only authority for the part set.
One server at a time (the leader of the table) appends to the log. No Keeper.

Stage 1 (read-only servers) is specified in detail. Stages 2 to 4 are an outline, and each gets its own design.

## Why {#why}

With `ReplicatedMergeTree` on a CAS pool the blobs are already shared, but the work and the coordination are not:

1. Every replica runs every merge and mutation. `execute_merges_on_single_replica_time_threshold` covers merges only:
   `ReplicatedMergeTreeMergeStrategyPicker::shouldMergeOnSingleReplica` tests for `MERGE_PARTS`.
2. Replication through Keeper repeats what the shared storage already gives.
3. A new server must clone every part (one relink per part) before it is useful, so the cluster cannot grow and shrink cheaply.

## Goals {#goals}

- A merge or a mutation runs once per table.
- A server can join for `SELECT` without copying data and without adding refs, and can leave without cleanup by hand.
- All state of the table is in the object store.
- Each stage is useful without the next one.

## Non-goals {#non-goals}

- Replacing `ReplicatedMergeTree` on CAS, or changing its behaviour.
- Several servers that append to one ref log at the same time.
- Transactions over several tables. `ON CLUSTER` and `Replicated` databases keep using Keeper.
- Stores without conditional writes.

A result is a failure, even if it works, when it can lose committed data, or when it weakens the one-writer rule of the tables that exist today.

## Approaches {#approaches}

| Approach | Trade-off | Decision |
|---|---|---|
| One leader per table appends to the log; every server reads it | Keeps the one-writer rule of `CasRefLedger`. Inserts pause while the leader changes | **Chosen by the owner** |
| Every server appends with `If-None-Match` on the next log key | No pause. Every commit can conflict, and the core of `CasRefLedger` is rewritten at once | Rejected |
| `SimpleReplicatedMergeTree` ([PR 136245](https://github.com/ClickHouse/ClickHouse/pull/136245)) over CAS | Needs Keeper. Every replica that has the source parts still merges. One root per server stays | Rejected: misses goals 1 to 3 |
| `ReplicatedMergeTree` with the settings of today | Misses mutations, Keeper and cheap joins | Rejected as the end state |

Keeper is replaced as follows (owner's decision: all state on S3):

| Need | On S3 |
|---|---|
| Part set, block numbers, insert deduplication, mutations, table schema | Records of the ref log. One record is atomic, so everything that must change together goes into one record |
| Leader of the table | A lease object with conditional replace, as the mount lease today |
| Pins of readers | One object per reading server |
| Watch | Polling, plus an HTTP hint from the leader. A lost hint only delays |

## What exists today {#today}

- A read-only CAS disk opens the root named by its `cas_server_root_id`. It takes no lease, runs no GC and writes nothing. With the id of another server it reads that server's tables.
- `MergeTree` on read-only disks re-reads the part list every `refresh_parts_interval` (`MergeTreeData::refreshDataPartsOnce`).

Four things are missing:

1. **The CAS disk does not re-read a loaded table.** `ContentAddressedMetadataStorage` does not override `IMetadataStorage::refresh`. A resident ref table is recovered again only after the 256 MiB cache evicts it, so the reader keeps an old part set, or jumps to a new one at a random moment.
2. **Parts that vanish are not dropped.** `refreshDataPartsOnce` in this line only adds parts. Upstream `master` also forgets unlisted parts.
3. **The writer does not know about readers.** It removes the parts replaced by a merge or a mutation after `old_parts_lifetime` (480 s), and the parts of `DROP PARTITION`, `DROP PART` and `TRUNCATE` at once (`remove_time = 0`). A query on a reader can lose its part.
4. **The schema is local.** An `ALTER` on the writer does not reach a reader.

## Stage 1: read-only servers {#stage-1}

A server without a lease runs `SELECT` on a table that another server writes. The writer can be any `MergeTree` family engine on a CAS disk, `ReplicatedMergeTree` included. No new engine and no change of the pool format.

```text
writer srv1 (as today)                       reader r1 (new)
  cas/ns/stream/<life>/_log/...   ------->   follows the log, applies new records
  cas/ns/state/<life>/_ckpt       ------->   once a minute: did it fall behind a snapshot
  blobs/, cas/manifests/srv1/     ------->   reads the data
  part cleanup                    <-------   gc/readers/r1: the oldest position in use
```

What the user configures on the reader:

```sql
-- disk `cas_srv1`: type of the writer's CAS disk, <readonly>true</readonly>, <cas_server_root_id>srv1</cas_server_root_id>
ATTACH TABLE t UUID '<uuid of the table on srv1>' (...) ENGINE = MergeTree ORDER BY ...
SETTINGS storage_policy = 'cas_srv1', refresh_parts_interval = 10;
```

### Follow the log {#follow}

`ContentAddressedMetadataStorage::refresh` updates every resident ref table of a read-only disk. One call per disk and interval, whatever the number of tables that ask.

For each table:

1. `GET` the next key of the log. If it exists, apply the record and go on with its successor (`walkRefChain`). A record that exists is committed history, so `_ckpt` is not needed to trust it.
2. Stop at the first absent key, or at a terminal record (`RemoveNamespace`).
3. After the catalog check below, publish the new state at once. A query sees a whole transaction or none of it.

An absent key normally means "nothing new". It can also mean that the reader fell behind: GC deletes logs strictly below the snapshot that `_ckpt` names, and then the next key stays absent forever. So the reader also reads `_ckpt` when the key is absent and the last such check is older than `cas_follow_checkpoint_check_sec` (60 s). If `checkpoint_snapshot_id` is above the applied position, the table is recovered again from that snapshot. Until the check the reader serves an older state, never a wrong one.

After the walks the catalog is read once per refresh, before the new states are published. A table whose row is gone, `Removing`, or has another life is reported as removed by the writer: its queries fail with a clear exception, and nothing is served from the old life.

**A read-only pool sends no writes.** Today only comparisons with epoch 0 stop three writers on the read path: recovery (tombstone, `_ckpt` stamp), `sweepStalePrecommitsForRead` and `maybeScheduleSnapshotPublish`. The unarmed mount fence allows mutations. Add one explicit read-only refusal below all three.

**A running query keeps its parts.** Files are resolved through the current ref state on every access (`CachedPartFolderAccess::getView`), so a refresh that applies a removal would break a query whose blobs still exist. The reader keeps the superseded refs until no loaded part uses them.

An idle table must cost one `GET` per refresh, one more per minute, and no `LIST`. Today listing a table directory also sends a `LIST` of the namespace files, so the refresh needs a way to list parts only. At 10 s and the AWS list price the `GET`s are about $0.12 per table, server and month; the `LIST` would add about $1.30. One object with the tails of all tables of a writer (CAS-661) would replace the `GET`s; stage 1 does not depend on it.

### Drop vanished parts {#vanished-parts}

Take the upstream behaviour: a read-only table forgets the parts that its disks no longer list. Prefer a backport of the upstream change over our own code in `MergeTreeData.cpp`. A disk that failed to list must not make parts vanish.

### Pins {#pins}

Stage 1 is delivered in two steps.

**Step 1a, no pins.** The documented limit: a query on a reader can fail with `FILE_DOESNT_EXIST` when it runs longer than `old_parts_lifetime` after a merge or a mutation replaced its part, or when the writer drops the part. A drop leaves only the time until GC deletes the blobs. The query cannot return bytes of another part, because blobs and manifests are write-once.

**Step 1b, pins.** Each reading server owns one object, `gc/readers/<reader_id>`:

| Field | Meaning |
|---|---|
| `reader_uuid`, `seq` | Identity and renewal counter |
| `pins` | Per root and life: the log position of the oldest part set that a query of the table still uses, or of the loaded part set when there is no query. Not the applied position of the disk: a table loads its parts later than the disk applies the log |

- Pins are opt-in: a read-only disk with `cas_reader_id` uses them. If it cannot write its object, the disk does not start. Without the setting the disk works as in step 1a.
- The reader creates its object before it loads a table, and renews it as a mount lease is renewed.
- The writer takes `P` = the end of the log when the cleanup first sees the part as outdated. `P` lives in memory; after a restart it is taken again, later, which is safe. The writer may remove the part when every live reader has a pin at or above `P`.
- The rule is exact when a covering part is in the log before `P`: merges, mutations, and the drops of `MergeTree` outside a transaction. Where no covering part exists (`DROP PART` in the middle of a partition, a drop inside a transaction) or it comes later (`DROP_RANGE` of `ReplicatedMergeTree`), a reader can still use the part at `P`, and its query can fail as in step 1a.
- A reader is dead when its object did not change for the observation threshold of mount leases, measured on the writer's clock. Its pin is then ignored and its object deleted.
- `cas_reader_pin_max_age_sec` limits how long a pin can hold space. After that the writer ignores the pin, and the query can fail as in step 1a.
- The writer finds readers with `LIST`. A missed reader costs a failed query, not data, so `LIST` is acceptable here. It must not be used this way for anything that authorizes a delete of live data.
- `DROP PARTITION`, `DROP PART` and `TRUNCATE` return at once as today, but the removal of their parts waits for pins. `DROP TABLE` and `DETACH PARTITION` do not wait for readers.

Step 1b needs two small hooks in `MergeTreeData`, which is shared upstream code. In the cleanup of the writer (`grabOldParts`): "may this outdated part be removed now", with the answer "yes" for every other disk. In the reader: the oldest part set in use.

Credentials: step 1a needs read rights only. Step 1b also needs write and delete under `gc/readers/`.

### Limits of stage 1 {#stage-1-limits}

- **Only parts on the CAS disk are visible.** A table with a hot volume on local disks shows a reader only its cold parts. This is the layout that is generally available today; a table that is fully on CAS is "Experimental". The reader refuses nothing and warns about nothing: it cannot see the policy of the writer.
- A change of several parts is not atomic for a reader, as on `MergeTree` today: it can see some parts of one `INSERT` into several partitions.
- With a `ReplicatedMergeTree` writer a reader can briefly show a part that is then rolled back, because the ref is published before the Keeper commit.
- No `INSERT`, merge, mutation or `ALTER` on a reader.
- A schema change on the writer needs the reader's table to be detached and attached with the new definition.
- One read-only disk per writer root. If the writer stops, readers keep serving the last state.
- Mutations that the writer has not written into parts yet are not visible on a reader.
- A cold start reads one manifest per part. A table with 1,000,000 parts costs 1,000,000 `GET`s (CAS-617).

### Observability {#observability}

Per read-only disk: the time since the last successful refresh, the number of tables recovered again because they fell behind, and (1b) the number of live readers and the oldest pin on the writer. Names follow the existing `CAS*` metrics.

### Tests {#tests}

- Unit: apply new records; fall behind a snapshot while the next key is absent; a reader that was stopped for longer than the check interval; an epoch change of the writer; a dropped and recreated table; a table evicted from the cache and recovered during a query; a removal applied while a query reads the part; no write request of any kind from a read-only pool.
- Unit (1b): a pin below `P` keeps the part, a pin at `P` releases it, a dead reader, an expired pin.
- Integration, two servers: `INSERT`, merge, `DROP PARTITION`, `TRUNCATE` and a writer restart become visible on the reader, with a `MergeTree` and with a `ReplicatedMergeTree` writer; a long `SELECT` survives a merge and the cleanup (1b).
- Force the order with fail points. No sleeps.

### Measurements and the gate to stage 2 {#gate}

Measure on S3: the time from `ATTACH` to the first query for 1,000 and 100,000 parts, the delay from `INSERT` to visibility, and requests per idle table. The owner decides on stage 2 with these numbers.

## Stages 2 to 4, outline {#later-stages}

### Stage 2: a table without a home server {#stage-2}

A new engine, working name `CASMergeTree` (not `SharedMergeTree`: ClickHouse Cloud uses that name). It is based on `StorageMergeTree`, where one server assigns block numbers, not on `StorageReplicatedMergeTree`.

- The namespace belongs to the table, not to a server root.
- A table lease names the leader. It is valid only while the mount lease of that server is valid, so a server renews one object, not one per table. A takeover raises the epoch of the table and writes the tombstone that closes the log of the old leader.
- Block numbers, deduplication, mutations and the schema become log records. Upstream `leader_election` of `MergeTree` refuses `ALTER` and mutations because it has no shared schema.
- New record kinds change the pool format: new version, and a setting that keeps the older write format.

With the lease of today a takeover after a crash takes at least about 40 s. Inserts fail or wait during that time, reads go on.

### Stage 3: INSERT on any server {#stage-3}

The receiving server uploads the blobs and the manifest, then sends the commit to the leader over HTTP. The leader checks deduplication, assigns the block number and appends. An unknown answer is resolved by the insert's block id, never by a blind retry.

GC decides today by the lease of the server that started a build. Here one server uploads and another commits. The uploader must keep its build active until the commit is known, and the manifest id must name the uploader's root.

### Stage 4: merges and mutations on any server {#stage-4}

The leader assigns each merge or mutation to one server and commits the result as in stage 3. An assignment has a deadline, and a late result is refused.

## Risks {#risks}

| Risk | Handling |
|---|---|
| Two leaders append to one log | The tombstone and the conditional create of today. TLA+ model before the code of stage 2 |
| GC deletes blobs of a commit that is on its way to the leader | New rule and TLA+ model before the code of stage 3 |
| A reader uses a part that the writer removed | Pins. The worst outcome is a failed query |
| A read-only pool writes into another server's root | A test that fails on any write request |
| A stuck reader holds space | Maximum age of a pin |
| Conflicts with upstream in `MergeTreeData` | One hook, and a backport where upstream has the change |
| Many small inserts cost one append each | Batching in the leader, as `appendRefOps` does today |

## Left to the builder {#left-to-the-builder}

Class and function layout, metric names, the encoding of `gc/readers/<reader_id>`, the default of `cas_reader_pin_max_age_sec`, and whether the refresh of many tables runs in parallel.
