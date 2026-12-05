# CAS pool statistics, version 1 {#cas-pool-statistics-v1}

Mini spec for step 7. Code read at `31dacca3263c` (`work/antalya-26.8/cas-observability`). Nothing was built or run.
`CAS/` is `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. `Gc.cpp` is `CAS/Gc/CasGc.cpp`,
`InDegree.cpp` is `CAS/Gc/CasBlobInDegree.cpp`, `Seal.h` / `Seal.cpp` are `CAS/Formats/CasFoldSealFormat.h` / `.cpp`.

## Design in five rules {#rules}

1. Statistics live in one new immutable object per GC generation and attempt, next to the fold seal:
   `gc/gen/<generation>/attempt/<attempt>/fold_stats.zst`. **No existing object changes**: not the seal, not `gc/state`.
2. The object names the seal it describes: `generation`, `attempt`, and a checksum of the seal bytes. A server
   continues or publishes statistics only when the triple matches the adopted seal.
3. A round never fails because of statistics. A failed read, decode, identity check, encode or write makes
   statistics unknown; the round goes on.
4. `checkFoldSealReservation` is not touched. Statistics are not part of namespace admission.
5. A server holds at most one statistics snapshot. Every pool metric, on leader and follower, comes from it.

Why this direction is the safe one:

| Choice | How it fails | Cost of the failure |
|---|---|---|
| values inside the seal | a seal over its cap, or a retry with other bytes, fails the fold (`LIMIT_EXCEEDED` at `Seal.cpp:214-223`; `CORRUPTED_DATA` at `InDegree.cpp:458-470`) | GC stops on the pool |
| statistics charged to `checkFoldSealReservation` (`CAS/Formats/CasRefCatalogFormat.cpp:377-402`) | fewer namespaces admitted | `CREATE TABLE` refused for an observational feature |
| separate object, failures ignored (chosen) | numbers absent | sums of existing namespaces lost until those tables are dropped |

## What a round already knows {#round-knows}

| # | Value | Where today | Exactness | Scope | Operator question |
|---|---|---|---|---|---|
| 1 | namespaces by state | `catalog_snapshot.catalog.entries` (`Gc.cpp:2363`, `:4050`); `NsState` (`CAS/Formats/CasRefCatalogFormat.h:31-36`) | exact at the round's catalog cut | pool | How many tables does the pool hold; how many are being created or dropped? |
| 2 | namespaces stuck in removal | `stuckRemovalWarning` per walk-plan row (`Gc.cpp:231-239`, `:1659-1671`, called at `:993`); today only the event `CASGCStuckRemovals` | exact for the cut | pool | Is a `DROP` not finishing? |
| 3 | held namespaces | `report.namespaces_held` (`Gc.cpp:4035`) | exact for the seal the fold wrote | pool | Is something blocking deletion? |
| 4 | server roots: live, released, fenced | `HeartbeatFloor` (`CAS/Pool/CasServerRoot.h:466-474`; `Gc.cpp:948-965`) | as of one `LIST` of `gc/server-roots/` | pool | How many servers mount the pool; are dead mounts left? |
| 5 | ref log objects | `ref_log_keys` (`Gc.cpp:999-1003`) | a `LIST` hint, "never a census" (`CAS/Gc/CasGc.h:298`); includes logs of removed lives | pool | Is the ref-log backlog growing? |
| 6 | condemned rows per GC shard: all, with confirmed intent, oldest candidate round | `CondemnedSummary` (`Seal.h:174-180`); filled at `Gc.cpp:4630`, carried at `:4175-4186` | exact, every shard, every seal | pool | How many blobs wait for deletion; is the queue stuck? |
| 7 | each condemned row: size, `standing` | `RetiredMergeResult::still_retired` (`CAS/Gc/CasBlobInDegree.h:34-43`, `:371`; `Gc.cpp:4612`, `:4630`) | exact for the pool: a shard with a condemned row is always reduced (`Gc.cpp:4541`, `:4578`) | pool | How many bytes wait for deletion? |
| 8 | surviving references and referenced blobs | `cur_edges`, `closeBlob` in the reducer (`InDegree.cpp:526`, `:870`, `:997`) | exact for a shard the round reduces; **nothing for a carried shard**, which reads no run (`Gc.cpp:4578-4585`) | one GC shard | How many blobs are referenced, by how many files? |
| 9 | per folded manifest: stored bytes, entries, placement, sizes | `foldManifestEdges`: `got->bytes` and `body.entries` (`Gc.cpp:1694`, `:1727-1736`, `:1745`); `ManifestEntry::size` (`CAS/Formats/CasPartManifestFormat.h:71`) | exact per body read | one ownership change of one life | How much data; how much of it inline? |
| 10 | fold cursor of a life | `ref_lives[life].coverage.last_folded_ref_id` (`Seal.h:136`, `:194`) | exact | life | (state, not a metric) says whether the fold starts at the first record |
| 11 | seal size | `seal_body.size()` (`Gc.cpp:4766-4767`), phase key `seal_bytes` | exact | generation | How large is GC's own state? |
| 12 | duration, status, last success of an attempt | `GcLiveState` (`CAS/Gc/CasGcLiveState.h:75-84`), set at `CAS/Gc/CasGcScheduler.cpp:457-464` | exact | this server | How long did the last round run? |

Values that look available and are not what an operator would think:

| Value | What it is |
|---|---|
| `read_ahead_blobs` (`Gc.cpp:4678`), `deltas_emitted` (`:4029`) | blobs and reference changes the round touched, not blobs or references of the pool |
| `manifest_keys_listed` (`Gc.cpp:1619`), `intent_keys_listed` (`:4383`) | one page of a cursor sweep, not a count |
| `blobs_pending_delete` of `RoundFinish` (`Gc.cpp:4694`) | `pending_total`: rows with a confirmed intent. It includes `standing` rows, whose body is gone, and excludes candidates |
| `CASGCPendingReclaim_<disk>` (`CAS/Gc/CasGcScheduler.cpp:378-380`) | condemned minus delete answers of this process since start; resets on restart, wrong after a leader change |
| row 7 `size` | payload bytes: GC subtracts the blob header (`Gc.cpp:2522-2530`). Stored bytes add `blob_header_len`, as `previewDeletes` does (`Gc.cpp:6020-6025`) |
| row 9 | only the manifests whose ownership changed in this round; nothing about manifests folded earlier |
| row 12 on a follower | the duration of its own `Skipped` attempt (`CasGcScheduler.cpp:460` sets it for every status) |
| stored bytes of blobs | no source in GC: run rows carry no size, and GC never lists `blobs/` |

## Version 1 metrics {#metrics}

Shape: asynchronous metrics keyed by `disk`, like `DiskTotal` (`src/Interpreters/ServerAsynchronousMetrics.cpp:429-431`).
Absent means the disk has no key. "Snapshot" is the statistics snapshot this server holds ([object](#object)).
A follower gets every pool value from the head of the adopted object. After a restart the pool values are absent
until the first scheduler tick reads the adopted object.

### Tier A: no stored state needed {#tier-a}

Every folding round recomputes these. The object carries them only to reach followers and restarted servers.

| Metric | Unit | Definition | Absent when |
|---|---|---|---|
| `CASNamespacesLive`, `CASNamespacesCreating`, `CASNamespacesRemoving` | namespaces | catalog rows by state at the round's catalog cut | no snapshot |
| `CASNamespacesStuckRemoving` | namespaces | `Removing` lives older than `gc_stuck_removal_rounds` without folded removal. Gauge successor of `CASGCStuckRemovals` | no snapshot |
| `CASNamespacesHeld` | namespaces | lives the fold holds below their ref-log end | no snapshot |
| `CASServerRootsLive`, `CASServerRootsFenced` | server roots | mount slots with a live lease; slots fenced by GC (`already_fenced` + `fenced_now`) | no snapshot |
| `CASRefLogObjects` | objects | ref log objects the round listed, not yet deleted by GC | no snapshot |
| `CASBlobsCondemned` | blobs | rows in the deletion pipeline: `condemned_total` summed over GC shards | no snapshot |
| `CASBlobsCondemnedBytes` | stored bytes | `size + blob_header_len` summed over rows that are not `standing` | no snapshot |
| `CASBlobsCondemnedOldestAgeRounds` | GC rounds | `round` minus the smallest `oldest_nonpending_condemn_round` | no snapshot, or no candidate row |
| `CASPoolStatisticsGeneration` | number | generation of the snapshot | no snapshot |
| `CASPoolStatisticsAgeSeconds` | seconds | now minus `written_at_ms` of the snapshot | no snapshot |
| `CASGCLastRoundDurationSeconds` | seconds | duration of the last attempt on this server that led a round (`Ok` or `Deferred`). Server value, not from the object | this server led no round since start |

`CASBlobsCondemned` replaces `CASGCPendingReclaim_<disk>` and `GcHealth::pending_reclaim`. It is durable, equal on all
servers, and right after a leader change. Readers to move: `tests/queries/0_stateless/05010_cas_gc_health.sh:51`,
`docs/en/antalya/cas/operations/monitoring.md:269`.

A pool-wide "last round duration" does not exist: a follower cannot measure it, and the object is written before
the deletes and the commit. Read the leader's metric (`CASGCIsLeader` = 1) or `RoundFinish.duration_microseconds`.

### Tier B: needs the statistics object {#tier-b}

| Metric | Unit | Definition | Absent when |
|---|---|---|---|
| `CASBlobsReferenced` | blobs | blob keys with at least one surviving reference in the adopted runs | no snapshot, or a GC shard has no count |
| `CASBlobReferences` | references | surviving references (one per file of a manifest that points to a blob). Deduplication by count is `CASBlobReferences / CASBlobsReferenced` | same |
| `CASManifestsOwned` | manifests | manifests owned by a committed ref or an unfinished part, over all lives of the cut | a life has an unknown count |
| `CASManifestsOwnedBytes` | stored bytes | stored size of those manifest objects | a life has unknown byte sums |
| `CASOwnedPayloadBytes` | bytes | size of all files of those manifests, blob and inline: the data before deduplication | same |
| `CASOwnedInlinePayloadBytes` | bytes | size of their files stored inside the manifest | same |
| `CASOwnedFiles`, `CASOwnedInlineFiles` | files | entries of those manifests; entries stored inline ([open point 1](#open)) | same |
| `CASNamespacesWithoutStatistics` | namespaces | lives of the cut with an unknown count or unknown byte sums. 0 exactly when all sums above are published | no snapshot |

### Tier C: the last `fsck` on this server {#tier-c}

`runFsckNow` (`CAS/ContentAddressedMetadataStorage.cpp:1182-1195`) keeps the counters of its last report and its end
time in memory. Name rule: `CASFsck` plus the SQL column of `kFsckFields` (`CAS/Tools/CasFsck.cpp:2076-2113`) in
PascalCase, so a rename of the columns in step 8 renames the metrics.

| Metric | `FsckReport` field | Answers |
|---|---|---|
| `CASFsckReachable`, `CASFsckDangling`, `CASFsckUnreachable` | `reachable`, `dangling`, `unreachable` | present and referenced; referenced and missing; present and unreferenced |
| `CASFsckPendingGc`, `CASFsckAwaitingGc`, `CASFsckUnaccounted` | `pending_gc`, `awaiting_gc`, `unaccounted` | why an unreferenced blob is still there |
| `CASFsckDistinctBlobs`, `CASFsckTotalBlobRefs` | `distinct_blobs`, `total_blob_refs` | exact deduplication by count |
| `CASFsckPhysicalBytes` | `physical_bytes` | stored bytes of the blobs and intents the scan found (`CasFsck.cpp:581`, `:1449`, `:1467`) |
| `CASFsckReferencedLogicalBytes` | `referenced_logical_bytes` | blob payload summed per reference; inline files excluded (`CasFsck.cpp:1287-1292`) |
| `CASFsckIntentsListed`, `CASFsckNamespaceJanitorPending`, `CASFsckNamespaceJanitorPendingBytes` | same names | debris waiting for GC |
| `CASFsckIsClean`, `CASFsckIsPartial`, `CASFsckAgeSeconds` | `clean`, `partial`, end time | can the numbers be trusted; how old are they |

- All absent until this server ran `SYSTEM CAS FSCK` on the disk. **Lost at restart.** Other servers never have them.
  Keeping them would need a store write by a diagnostic statement; not in version 1.
- The offline `cas-fsck` publishes nothing. `SYSTEM CAS FSCK` runs the summary scan only
  (`src/Interpreters/InterpreterSystemQuery.cpp:2757`).
- Never mixed with tiers A and B: another population at another moment.

### Other surfaces {#surfaces}

| Surface | Addition |
|---|---|
| `system.cas_gc` | `leader_server_root_id String` (from the snapshot when its `gc_id` equals `leader_gc_id`); `statistics_generation Nullable(UInt64)`; `statistics_time Nullable(DateTime)`; `statistics Map(LowCardinality(String), UInt64)` with the head field names as keys. A missing key is "unknown", never 0 |
| `system.cas_gc_log` | a `PhaseFinish` row of the new phase `WritePoolStatistics`: `statistics_bytes`, `is_statistics_written`, `is_parent_statistics_loaded`, `namespaces_without_statistics`, `namespaces_not_folded_from_start`, `namespaces_with_unread_manifests`, `gc_shards_without_counts`. `phase` is a string column (`src/Interpreters/ContentAddressedGarbageCollectionLog.cpp:89`): no schema change. `RoundFinish` gets nothing new |

## The statistics object {#object}

**Key.** `Layout::foldStatsKey(generation, attempt)` = `gcGenAttemptPrefix(generation, attempt) + "fold_stats"` plus the
`.zst` suffix of its format (`CAS/Formats/CasLayout.h:398-406`). Format id 27, `cas_fold_stats`: text family `Control`,
compression `Always`, object cap 256 MiB, line cap 64 KiB (the caps of `cas_fold_seal`, `CAS/Formats/CasFormat.cpp:162`).
Precedent: the outcome log is an attempt-scoped object under the same prefix, written with `create`, named by no seal
(`CasLayout.h:430-432`, `Gc.cpp:1285-1286`).

**Scoping.** `generation` is `snap_generation + 1`; `attempt` is `lease.seq`, bumped by every renew and steal
(`Gc.cpp:2664-2670`, `:6196`, `:6255`). Two leaders can produce the same generation, not the same attempt. `lease.seq`
restarts at 1 after a claim of a never-held lease (`Gc.cpp:6204-6208`), so the pair alone is not the identity: the seal
checksum is part of it.

**Writer.** The leader, in a new phase `WritePoolStatistics` in `runRegularRound`, right after `fold` returns
(`Gc.cpp:1067-1068`) and before the deletes. The seal is already written (`Gc.cpp:4770`); its bytes give
`seal_checksum` (the function of `RunRef::checksum`, `InDegree.cpp:1011`). One `op.create`. A conflict with equal bytes
is the leader's own write; any other conflict or error is logged and the snapshot stays in memory only.

**Adoption.** The replacement of `gc/state` (`Gc.cpp:1364-1379`) adopts `(generation, attempt)` and with it the seal
and the object at that prefix. The leader promotes its candidate to "held snapshot" only after that call succeeds. A
round that loses the commit drops the candidate; its object is debris under an unadopted attempt.

**Identity check, one rule for memory and store.** A snapshot `S` may be continued by a fold iff
`S.generation == snap_generation`, `S.attempt == snap_attempt` and `S.seal_checksum` equals the checksum of the
adopted seal bytes, which the fold reads anyway (`Gc.cpp:2439`). The held snapshot is tried first; otherwise one `GET`
of the object. This covers a leader that lost the lease and regained it, a commit whose answer was lost, and `REBUILD`.

**Layout.** Plain keys only; a reader skips unknown keys (`JsonObjectReader::skipUnknown`, `CAS/Formats/CasTextFormat.cpp:315-324`).
64-bit values are decimal strings. A field that is left out is "unknown".

| Line | Field | Type | Operator question it answers |
|---|---|---|---|
| head, 1 line, about 1.2 KiB | `generation`, `attempt`, `seal_checksum` | u64, u64, 32 hex | identity, no metric |
| | `round` | u64 | turns a condemn round into an age |
| | `written_at_ms` | u64 | How old are these numbers? |
| | `gc_id`, `server_root_id` | 32 hex, string | Which server leads GC? |
| | the nine tier A counts, `blobs_condemned_bytes`, `oldest_candidate_condemn_round` | u64 each | rows 1 to 7 above |
| | `blobs_referenced`, `blob_references`, `manifests_owned`, `manifests_owned_bytes`, `owned_payload_bytes`, `owned_inline_payload_bytes`, `owned_files`, `owned_inline_files`, `namespaces_without_statistics` | u64 each | pool totals, so a follower stops after the head |
| shard, 1 per GC shard, at most 114 bytes | `shard`, `blobs_referenced`, `blob_references` | u64 each | deduplication by count; stored because a carried shard reads no run |
| `{"head_end":<shards>}` | | | |
| life, 1 per life with a known count, at most 273 bytes, about 120 typical | `life` | 32 hex | key: the catalog incarnation, as in `Seal.h:194` |
| | `manifests` | u64 | How many parts, unfinished ones included? |
| | `manifest_bytes` | u64 | What do manifests cost in storage? |
| | `payload_bytes`, `inline_payload_bytes` | u64 | How much data; how much inline? |
| | `files`, `inline_files` | u64 | How many files; how many inline? |
| `{"n":<lives>}` | | | |

A life line without the five byte and file fields is a known count with unknown sums. A life with an unknown count has
no line.

**Missing, undecodable, not bound.** A 404, a decode error, a wrong `generation` / `attempt`, a checksum mismatch, a
failed read: the leader starts from "no parent" ([contract](#membership)), logs once, and the round goes on. Tier A is
complete in that same round. Reducer counts return shard by shard as shards are reduced. The object is written anyway.

**Size.** Lives with a line are at most the catalog entries. The widest life line (273 bytes: six 20-digit values) is
below the widest seal row charged per entry (about 390 bytes, `worstCaseEntryFoldReservationBytes`,
`CasRefCatalogFormat.cpp:319-343`). The widest shard line (114 bytes) is below the run row plus the condemned row
charged per shard (`:345-374`). So on a pool that admission accepted, the object is below the seal's reservation plus
its 1.2 KiB head. A gtest measures both widths through the real encoder. This is an argument, not a gate: an encode over
the cap writes nothing, the statistics are unknown, the round commits. Under-charging therefore cannot stop a fold, and
nothing is charged to admission.

**Servers that do not know the object.** They never read the key. Every lister of `gc/gen/` parses only the
generation, or compares the whole key with `foldSealKey`: `Gc.cpp:1868-1894`, `:2000-2028`, `:5651-5666`,
`CAS/Tools/CasMigratePool.cpp:623-627`. Same code on `altinity/antalya-26.6` at `7f385829bd3a` (`CasGc.cpp:1939`) and
`altinity/antalya-26.8` at `9455f4d53323` (`:2113`). An old leader writes a generation without the object: the next
new leader finds a 404.

**Collection.** No new `LIST`, no new deleter. `pruneSupersededGenerations` deletes `gc/gen/<g>/` as a prefix
(`Gc.cpp:5153-5154`), all attempts included; the hand-off reclaim does the same (`Gc.cpp:1460-1461`). On 26.6 too
(`CasGc.cpp:4194-4195` there). The adopted generation is never below the retention floor (`keep` is at least 2,
`Gc.cpp:5092`). Cost: one more key in an existing listing and batch delete per generation. Requests on the key count
under `CasObject::GcState` with no change (`CAS/Backend/CasRequestMetrics.cpp:92`).

**Who reads it.**

| Reader | When | Reads |
|---|---|---|
| leader that holds the adopted snapshot | every fold | nothing |
| leader after start, takeover, or an identity mismatch | its first fold | 1 `GET`, whole object |
| any server whose held snapshot is not the adopted pair, after a tick that did not fold | when the pair it observes changes | 1 `GET`; it uses the head and checks `generation` and `attempt` only |

A follower needs the adopted pair. `acquireOrRenewLease` decodes `gc/state` (`Gc.cpp:6187`) and returns `false` without
exposing it (`:6250`, `:6260-6261`). New: a member that records `snap_generation` and `snap_attempt` of that read. It is
separate from the steal observation (`rememberObservation`), which is recorded only for `allow_steal` (`Gc.cpp:6244-6249`).
A 404 is remembered per pair, so it is not asked again; the follower's pool metrics become absent. On a failed read
the follower keeps the older snapshot, and generation and age show that.

## Membership contract of the manifest sums {#membership}

**Population.** For a life `L` with adopted cursor `C`: the manifests that have an owner (a committed ref or an
unfinished part) after the ref log records of `L` up to `C`. This is the writer's `owned_manifests`
(`CAS/Pool/CasRefProtocol.cpp:317`, `:330`, `:346`). The names say "owned", not "parts".

**Trusted history.** The fold does not validate membership. `manifestEdgesOfTxn` gives `+1` for `AddPrecommit`, `-1`
for `RemovePrecommit` and `RemoveCommitted`, nothing for `Promote` and `Move` (`CasRefProtocol.cpp:794-811`). The
writer rejects a second owner and a removal of an absent binding at append and at replay (`CasRefProtocol.cpp:289-348`).
A log that breaks that invariant makes the sums wrong, as it makes the ref table wrong. One guard: a count or a sum
that would go below zero makes the life unknown.

**Counting, per record.** Changes are staged per ref log record next to `log_deltas` (`Gc.cpp:3570-3572`), dropped
with them when the record hits a hold (`:3655-3656`), and added to the life's round total where the record is fully
folded, the single cursor-advance site (`:3658-3681`). A namespace walked twice in a round reaches that site once per
record.

| Edge | Count | Sums |
|---|---|---|
| `+1` or `-1`, body read | +1 / -1 | plus / minus the five values of the body |
| `+1` of an unfinished part skipped because its build is dead and its body absent (`Gc.cpp:3591-3605`) | +1 | unknown |
| `-1` of an unfinished part whose body is absent (`Gc.cpp:3581-3582`) | -1 | unknown |
| a committed ref whose body is absent | no change: the record is held, the cursor does not pass it (`Gc.cpp:3608-3652`) | no change |
| count reaches 0 after a record | 0 | **all 0 and known again** |

**Which lives are known.** At the end of the fold, for each life of the new seal:

| Condition, from existing state | Result |
|---|---|
| the parent snapshot has a line for the life | parent values plus this round's changes |
| no parent line, and the life's cursor in the parent seal is `{0,0}` or the life has no parent row | known, from zero: the fold started at `{life_epoch, 1}` (`Gc.cpp:3189-3190`, `:3282-3283`) |
| otherwise: no parent snapshot, or the parent had no line | unknown: no line |

The state that decides is the parent seal row (`Seal.h:136`) and the parent snapshot. Nothing new is stored for it.

**`Removing` lives.** The seal has a row for every `Live` and `Removing` life (`Seal.h:193-194`), so both count. A
terminal `remove_namespace` record carries a removal of every remaining owner (`CasRefProtocol.cpp:173-178`,
`:474-482`), so folding it brings the count to 0. The life keeps a zero line until its catalog row is erased, which
needs the cleanup evidence in the adopted seal (`CAS/Gc/CatalogLifecycleReconciler.cpp:106`). A reborn namespace is
another incarnation and inherits nothing. `Creating` rows own nothing and are not counted as "without statistics".

**Ref-fold abort inside a committed round.** The abort clears `deltas` and restores the parent cursors
(`Gc.cpp:3940-3970`). The staged statistics are cleared in the same block. Every life keeps its parent values; the
round still commits and writes the object.

**Suppressed, stopped, deferred rounds.** A suppressed or stopped round that commits counts what it folded: its
cursors advance. A deferred round folds nothing and writes nothing; the snapshot stays.

**Leader change mid-life.** The new leader loads the adopted object and continues. If the object is missing or not
bound, every life with a cursor above `{0,0}` is unknown until its catalog row is erased. Same after a round led by an
older binary, and after `SYSTEM CAS GC REBUILD`, which writes a seal and no object (`Gc.cpp:5897`) and whose cursors
are above zero (`Gc.cpp:5754`).

**Reducer counts.** Per GC shard: reduced now, counted in `closeBlob`, orphan retirements included (`InDegree.cpp:980-986`);
carried with a parent shard line, copied; carried with no parent run (`Gc.cpp:4188-4193`), zero; otherwise unknown.
With the default `gc_shards` = 1 (`CAS/ContentAddressedSettings.cpp:67`) the totals appear at the first fold that has
any change or any condemned row.

## Not in version 1 {#not-v1}

| Left out | Why |
|---|---|
| deduplication in bytes | **does not fall out of the manifest sums.** They give the bytes before deduplication (`CASOwnedPayloadBytes` minus `CASOwnedInlinePayloadBytes`). The bytes of distinct referenced blobs need a size per blob in the runs, or the union of blobs over all lives: new stored state. At write time, per server: `CASBlobsWrittenBytes`, `CASBlobsReusedBytes` (`src/Common/ProfileEvents.cpp:827`, `:829`). Exactly, at one moment: `fsck` ([open point 4](#open)) |
| sums for lives not folded from their first record | needs a baseline pass (owner: none) |
| stored bytes of blobs, blob count of the store | no `LIST` (owner); `CASFsckPhysicalBytes` has them |
| stored bytes of GC's own state | run sizes of carried shards would need a stored field; `seal_bytes` is in the phase row |
| per-namespace values as metrics or columns | cardinality; table sizes are in `system.parts` |
| pool-wide round duration | not measurable by a follower |
| head values in `gc/state` (no follower `GET`) | puts optional keys for introspection into the commit object |
| `fsck` results that survive a restart | a store write from a diagnostic statement |
| statistics from `REBUILD` | owner: not a baseline |

## Cost {#cost}

| | Requests added | 
|---|---|
| folding round, leader holds the adopted snapshot | 1 `PUT` |
| folding round, first after start, takeover or mismatch | 1 `GET` (404 when absent) + 1 `PUT` |
| deferred round, `REBUILD` | 0 |
| a tick that did not fold, on a server whose snapshot is not the adopted pair | 1 `GET` per change of the pair, so at most 1 per tick (`gc_interval_sec`, default 60) |
| `LIST`, `HEAD`, `DELETE` | 0; the object is one more key in the prune's existing listing and delete |

The two `GET`s are not at a place where the fold reads today. The leader's is once per leadership change. The
follower's is what "a follower shows the adopted statistics" costs; without it followers show tier C only.

Memory: about 130 bytes per life with a line, held by the leader between rounds, plus the changed lives during a fold;
16 bytes per GC shard; the encoded object once per fold (about 120 bytes per life before compression). A follower
keeps the head only. `fsck`: one struct of counters.

Code, rough: `CAS/Formats/CasFoldStatsFormat.{h,cpp}` 250 lines; `CAS/Gc/CasGcStatistics.{h,cpp}` (accumulators, merge
with the parent, identity check; no I/O) 250; `Gc.cpp` / `CasGc.h` 200; reducer 20; `CasFormat`, `CasLayout` 15;
scheduler and `GcLiveState` 100; `ServerAsynchronousMetrics.cpp` 80; `StorageSystemCasGc.cpp` 30; `runFsckNow` 30;
`cas-inspect` decoder 30. About 1,000 lines of product code, about 800 of tests, docs apart.

## Tests {#tests}

| # | Behaviour |
|---|---|
| 1 | new pool: after the first fold every tier A and B value equals a count made by the test itself |
| 2 | codec: round trip; an unknown key is skipped; a missing field reads as unknown; caps refuse before the write |
| 3 | leader change: the new leader continues from the adopted object; totals equal an uninterrupted run |
| 4 | restart of the leader: the same; before its first tick the pool metrics are absent |
| 5 | a leader that lost the lease and regained it after another leader folded does not reuse its held snapshot |
| 6 | missing object: lives above cursor zero are unknown, sums absent, `CASNamespacesWithoutStatistics` exact, new lives known, the round commits |
| 7 | undecodable object, wrong pair inside, wrong `seal_checksum`: as test 6; no exception leaves the round |
| 8 | failed statistics `PUT`, same leader: the next fold continues from memory and writes a full object; followers show nothing in between |
| 9 | a life not folded from its first record stays unknown; when its table is dropped and the catalog row erased, the sums appear |
| 10 | dead unfinished part skipped, and removal with an absent body: count moves, sums unknown, sums return at count 0 |
| 11 | a record at a hold is not counted; it is counted once when the hold clears, also when the namespace is walked twice in the round |
| 12 | ref-fold abort inside a committed round: every life keeps its parent values |
| 13 | a suppressed round counts; a deferred round writes nothing |
| 14 | a `Removing` life counts until its terminal removal folds, is zero until its row is erased; a reborn namespace starts new |
| 15 | lost commit: the candidate is never published; its object goes with the generation prefix |
| 16 | pruning and hand-off reclaim leave no `fold_stats` object behind |
| 17 | `REBUILD`: statistics unknown afterwards, the held snapshot is not reused |
| 18 | mixed version, old adopts new: a generation with the object is read, folded and pruned by a build without this change (26.6 image; gtest twin: a foreign key under the attempt prefix) |
| 19 | mixed version, new adopts old: a generation without the object gives test 6; alternating leaders never fail a round |
| 20 | reducer counts: carried shard keeps its values; one unknown shard hides the totals; a shard with no run is zero; an orphan retirement lowers the references; run with `gc_shards` > 1 |
| 21 | `CASBlobsCondemnedBytes` equals the sum of the `candidate` and `pending` rows of `previewDeletes`; `standing` rows add nothing |
| 22 | widest life and shard lines against the seal reservation; an encode over the cap writes nothing and the round commits |
| 23 | follower: shows the adopted head after a generation change with one `GET`; absent after a 404; `system.cas_gc` map has no key for an unknown value |
| 24 | `CASFsck*`: absent before a run, present after, absent after restart and on other servers |
| 25 | `CASGCPendingReclaim_<disk>` is gone; `05010_cas_gc_health` reads `CASBlobsCondemned` |

## Open points for the owner {#open}

1. **Per-life field set.** A sum added later is unknown for every life that exists then, by the "from the first
   record" rule. Recommendation: take `files` and `inline_files` now (about 40 bytes per life line), nothing else.
2. **A failed read of the parent object (not a 404) and a failed write.** Rule 3 drops the statistics. Cost: a
   transient error at a takeover loses the sums of all existing lives for good. The other way, failing the attempt,
   lets a broken statistics object stop GC. Recommendation: keep rule 3; the exposure is "takeover and a failed `GET`
   in the same round".
3. **Name of the backlog metric.** `CASBlobsCondemned` counts every row, `standing` included (body gone, intent not
   yet removed). The log column `blobs_pending_delete` is another population (`pending_total`). Recommendation: the
   two new names as proposed, the column unchanged, `CASGCPendingReclaim_<disk>` removed.
4. **Deduplication in bytes through `fsck`.** `fsck` has the stored size of every reachable blob in hand
   (`CasFsck.cpp:1456-1496`) and does not sum it. One new field gives the exact ratio at scan time with no GC state.
   Recommendation: add it in step 8, with the `fsck` field renames.
5. **Existing pools.** After the upgrade every table is "not folded from its first record". The six manifest sums stay
   absent until the last such table is dropped, which on a production pool may be never; tier A, the reducer counts and
   tier C work at once. Recommendation: accept, and ship the sums in the same release as the object: every release
   without them adds lives that can never be known.

## Not verified {#not-verified}

- No build, no test, no fault injection: every statement is from reading code.
- Compression ratio of the object, and the cost of a 10 MiB `PUT` per fold on a pool with 100,000 tables.
- Builds older than `altinity/antalya-26.6` at `7f385829bd3a`; on 26.6 and 26.8 only the seal probe, the prune and the
  seal decoder were read.
- That no code outside `CAS/`, `programs/disks`, `src/Interpreters`, `src/Storages` lists `gc/gen/`.
- The exact widths 273, 114 and 390 bytes: counted by hand from the field names, not through an encoder.
- How often the two unread-body cases happen on a real pool.
- Whether `CasObject::GcState` is the label the owner wants for the new key in `cas_requests_total`.

## Changes after review {#after-review}

Review: `tmp/gc-bastille/review/observability/sol_stats.findings.txt` (sol, APPROVE WITH CHANGES; 2 MAJOR, 6 MINOR).
The claims about the code, the write point, the membership contract, the prune and the old builds checked out. This
section overrides the text above where they differ.

### Corrections {#r-corrections}

- **A follower checks the seal checksum too.** Accepting the pair alone could publish an object bound to another
  seal. `acquireOrRenewLease` reads no seal (`CAS/Gc/CasGc.cpp:6187`), so a follower pays one more `GET` (the adopted
  seal) per change of the adopted pair, or reads only the seal's checksum where one is exposed. A leader takes the
  parent checksum from the existing `readFoldSeal` (`CasGc.cpp:5180-5186`) and the new one before the seal bytes
  leave scope (`:4766-4770`).
- **Complete and head-only snapshots are different things.** A follower keeps the head only. A snapshot continues a
  fold only if it is complete; a head-only one with the right identity is loaded in full first.
- **A failed write is not an absent object.** The write may have landed, or another body may sit at the key. Any
  occupant passes the identity check before use; "not written" is said only after a definite refusal.
- **`system.cas_gc` gets typed `Nullable(UInt64)` columns, not a map:** `statistics['missing']` reads 0, which
  breaks "unknown is never 0".
- **Metric keys.** State how the surviving `CASGCIsLeader_<disk>`, `CASGCLastSuccessAgeSeconds_<disk>`,
  `CASGCWedgedNamespaces_<disk>` (`src/Interpreters/ServerAsynchronousMetrics.cpp:409-417`) and the new ones are
  keyed: one convention for all, the existing `_<disk>` suffix.
- **Compatibility, narrower claim.** Normal adoption and whole-prefix collection are right on the named builds.
  Two cases need tests: migration treats any key under a generation prefix as history when state is absent or the
  generation is zero (`CAS/Tools/CasMigratePool.cpp:620-659`); `cas-inspect` rejects an unknown key
  (`CAS/Tools/CasInspect.cpp:582-585`) and gets a decoder.
- **Collection cost.** "No additional listing pass", not "0 requests": one more conditional delete per object,
  sometimes a `HEAD` before it, and the key can push a listing over a page boundary (`CasGc.cpp:5048-5063`).
- **`CASServerRootsLive`** is GC's liveness classification: a dead unfenced mount counts as live until the
  observation threshold passes, notably after a takeover (`CAS/Pool/CasServerRoot.cpp:1431-1445`).
- **"Count reaches 0 makes the sums known again"** holds only for a count that was already known exactly; an
  unknown count or a net-zero change of a round does not restore them.
- **More tests:** takeover by a server with a head-only snapshot; follower checksum mismatch; commit landed with a
  lost answer against a refused commit and replay; stop after the seal creation; another body at the statistics
  key; a record with several edges held after earlier reads succeeded; resurrection and sparing with surviving
  references; empty and standing-only runs.

### Cost of the per-life lines {#r-cost}

| Namespaces | Body, typical / widest | Transfer at 10 to 100 MB/s |
|---|---|---|
| 1,000 | 0.12 / 0.27 MB | 1 to 27 ms |
| 10,000 | 1.2 / 2.7 MB | 12 to 273 ms |
| 100,000 | 12 / 27 MB | 0.12 to 2.7 s |

Every folding round rewrites the whole body; encoding, compression and latency come on top. It is the cost of one
more seal-sized write per round.

### Smallest useful version {#r-smallest}

The reviewer's answer and the author's recommendation agree: **version 1 = tiers A and C plus the reducer counts.**
The object is the head and one line per GC shard, O(shards). It keeps the seal identity and the publication gated by
the commit. Out: the per-life lines, the membership bookkeeping in the fold, the six manifest sums and
`CASNamespacesWithoutStatistics`.

Reason: on an existing pool the six sums stay absent until every table that existed at the upgrade is dropped,
which may be never, while their machinery is the larger and riskier half of the change (staging in the fold next
to `log_deltas`) and the only part whose cost grows with the number of tables. The reducer counts work on existing
pools and return shard by shard.

What an operator loses without the sums: the amount of data before deduplication, the inline share, the manifest
count and bytes. Sources that remain: `system.parts` for table sizes; `CASFsck*` for an exact picture at scan time;
the write-time events `CASBlobsWrittenBytes`, `CASBlobsReusedBytes`. Adding the sums later is possible: lives that
exist then start unknown, as they would today.

**This is the owner's decision**: it narrows his recorded choice (manifest sums for lives folded from their first
record).

## Decision {#decision}

Version 1 is the smallest useful version: tiers A and C and the reducer counts. The object is the head and one line
per GC shard. The six manifest sums, `CASNamespacesWithoutStatistics` and the per-life lines are not built now.

The full version follows the repair of `SYSTEM CAS GC REBUILD` (CAS-141, CAS-142, CAS-144, CAS-145). A working
`REBUILD` folds every live manifest into empty priors, so it is the baseline that makes the sums known on a pool that
predates them. Planned for that stage:

- the six manifest sums with their per-life lines;
- **payload bytes of referenced blobs, counted by increments without a size in the runs:** the reducer adds a
  blob's size to its shard's sum when the blob's in-degree goes from 0 to 1 and subtracts it when the in-degree
  reaches 0. Both moments have a delta of this round, and the delta's size comes from the manifest body the fold
  read. The sum lives on the shard line of the statistics object. It is known only on an unbroken chain of objects
  from a zero baseline (a new pool, or `REBUILD`); a round led by a build without the feature, a lost object or a
  removal whose manifest body is absent makes the shard unknown until the next `REBUILD`.
  Study: `tmp/gc-bastille/research/observability/STEP7-BLOB-SIZE-IN-GC-STATE.md` (option b).

Consequences for version 1:

- The shard line and the head are read with `skipUnknown`, so the later fields need no format change.
- Tier C metrics take the names of the `fsck` fields as renamed with the command output
  (`blobs_reachable`, `blobs_missing`, `manifests_missing`, `blobs_reachable_stored_bytes`,
  `referenced_payload_bytes`, `status`, `is_partial`, ...): one metric per field of the `fsck` field table, name
  `CASFsck` + the field in PascalCase, `_<disk>` suffix.
- Tests 6, 9 to 12 and 14 of [Tests](#tests) apply only as far as they concern the reducer counts and tier A; the
  membership contract section is not implemented.
