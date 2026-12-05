# Exclusive offline GC baseline rebuild: `clickhouse-disks cas-gc-rebuild` {#exclusive-gc-rebuild}

Code read at `work/antalya-26.8/cas-observability`, `330d601f1ad0`. Nothing was built or run.
`CAS/` is `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. `Gc.cpp` is `CAS/Gc/CasGc.cpp`,
`Migrate.cpp` is `CAS/Tools/CasMigratePool.cpp`, `Sweep.cpp` is `CAS/Gc/CasOrphanManifestSweep.cpp`,
`InDegree.cpp` is `CAS/Gc/CasBlobInDegree.cpp`. Tasks: CAS-506, CAS-141, CAS-142, CAS-144, CAS-145, CAS-498, CAS-44.

## Decision {#decision}

- The rebuild runs only as `clickhouse-disks cas-gc-rebuild [--force] [--grace-seconds N]` on a stopped pool.
- The tool proves that no server is alive with the guard of `cas-migrate-pool`, moved into one shared helper.
- It then takes the GC lease by a conditional write on the `gc/state` version it checked. A held lease is no refusal.
- Every artifact attempt is a `lease.seq` the tool reserved in `gc/state` first. `seq` is never rewound. No give-back.
- The commit is a conditional write, after a recheck of every mount slot and of `gc/hb`.
- The rebuild writes the pool statistics object bound to its seal.
- `SYSTEM CAS GC REBUILD` is removed: parser, AST, interpreter, access type, storage method, tests, docs.
- Manifest and ref chain reads use the read-ahead of the GC round: about 2 hours become about 8 minutes.
- An undecodable or absent `gc/state` is rebuilt from a cold `LIST`: owner decision, [open point 1](#open-points).
- The audit is the tool's output line and exit code. `system.cas_log` is not reachable from the tool.

**Failure asymmetry.** A baseline that misses one live edge loses data at the next touch of that blob
(`InDegree.cpp:883-884`). A refusal costs downtime and an extra edge costs space. So every unclear case refuses
or over-protects.

**Given, not reopened.** Stopped servers and fenced mount slots are sufficient exclusivity. The SQL command gets
no compatibility stub and no changelog line. HEAD-before-PUT and reuse by `HEAD` stay. The format is frozen since
26.6.4; a cold `LIST` in recovery is trusted; external deletion is not detected; a refusal leaves no new object.

## Operator procedure {#operator-procedure}

| When to run | Sign | Flag |
|---|---|---|
| Damaged GC bookkeeping | every round fails with `CORRUPTED_DATA` and a text of the table at `debugging.md:150-163` | none |
| Lost `gc/state` on a pool with history | `gc/state` absent, objects under `gc/gen/` | none |
| Suspected wrong baseline | an older rebuild ran on the pool; `cas-fsck` reports `stale-edge` | `--force` |
| Statistics baseline | later stage only: today a round that reduces a shard counts it (`Gc.cpp:4698-4700`) | `--force` |

1. Stop every server and tool of the pool. A clean stop is faster: it leaves a terminal slot.
2. Run `clickhouse-disks -C config.xml --disk <disk> --query 'cas-gc-rebuild [--force]' 2>&1 | tee rebuild.log`.
   The disk config is the server's own, writable. Keep the log: it is the audit.
3. Start the servers after the line `rebuild complete: servers may start now` and exit code 0, not before.
4. GC resumes at the second tick of the first server's loop: a loop takes a frozen lease after one interval
   (`Gc.cpp:6659-6690`; `cas_gc_interval_sec`, default 60).

| Step | The tool checks | Prints | Waits |
|---|---|---|---|
| R1 | `_pool_meta` at reader generation 4; a healthy `gc/state` without `--force` stops here (a state at generation 0 is judged at R4, `Gc.cpp:5978-6018`) | `R1: pool at reader generation 4`, or the refusal | none |
| R2 | every mount slot: the listing plus the roots the catalog names (`Migrate.cpp:459-487`); a slot neither fenced nor released is watched, then fenced | `R2: server root 'X' holds a mount lease; it is fenced if it does not renew for N ms`; `R2: server root 'X' fenced` | per silent slot: lease × 1.05 + 1 s (`CAS/Pool/CasServerRoot.cpp:1257-1266`); 43 s at the default 40 s lease |
| R3 | no slot and no GC pair moved | `R2: waiting N ms in which no mount slot and no GC lease may move` | grace: max(120 s, `cas_request_window_ms`) (`Migrate.cpp:58`, `:154`) |
| R4 | `gc/state` read once; health; lease taken on that version | `R4: GC lease of owner <id> seq S taken as seq S+1` | none |
| R5 | catalog, checkpoints, ref chains, manifests | progress every 10 s with an estimate, as `Migrate.cpp:290-328` | the reads |
| R6 | seal and statistics object written | `R6: fold seal and statistics at generation G attempt A` | none |
| R7 | every slot token and `gc/hb` as R3 left them; then the conditional commit | `R7: no mount slot and no GC heartbeat moved; gc/state committed` | none |
| R8 | slots again | the line of `rebuildReportFields` (`Gc.cpp:6891-6908`) plus `is_statistics_written`; `rebuild complete: servers may start now` | none |

The slot watch is the time a dead holder could still write, the rule GC uses to fence a mount. The grace is the
longest time a request of a stopped member can still land (`CAS/Tools/CasMigratePool.h:16-18`). After a clean stop
only the grace is waited. `--grace-seconds` overrides it, for tests.

### Refusals {#refusals}

Every refusal prints one line, exits with code 1 and installs no baseline.

| Line starts with | Cause | Action |
|---|---|---|
| `gc/state and every referenced artifact are healthy` | no `--force` | add `--force` if a rebuild is intended |
| `mount slot of server root 'X' changed during the rebuild` | a server of `X` is alive or was started | stop it, run again |
| `GC lease of owner <id> moved during the rebuild` | a GC loop is alive, or a late commit of a stopped one landed | stop it, run again |
| `gc/state changed under the rebuild` | another tool run, or a started server took the lease | stop it, run again |
| `the prior fold seal ... is MISSING` / `UNDECODABLE`; `a fold seal exists at generation` | the holds cannot be read (`Gc.cpp:5834-5855`), or a `LIST` hid a seal (`Gc.cpp:2002-2014`) | no repair: recreate the pool |
| `committed ref ... DATA LOSS` | a committed part names a missing manifest (`Gc.cpp:6137-6143`) | `cas-fsck` first |
| `live precommit ... cannot be read` | an unfinished part names an unreadable manifest (`Gc.cpp:6154-6162`) | see [effect on pool state](#effect-on-pool-state) |

### A server started during the run {#server-started}

| When | What happens |
|---|---|
| R2, R3 | its slot appears or changes: refusal before any GC write |
| R5, R6 | refusal at R7, or earlier when its GC loop takes the lease and a renewal of the tool conflicts |
| between R7 and the commit | the baseline lands; R8 names the server and the tool exits with code 1 |

The last row is a window of one request. A baseline taken with live writers is edge-safe by reading: each life's
cursor is exact, and the next fold starts after it (`CAS/Pool/CasRefProtocol.cpp:1274-1291`, `Gc.cpp:6127`).
No test shows that today, so the tool reports the case and the operator runs it again. Tests 12 and 13 pin it.

## Admission {#admission}

One new unit, `CAS/Tools/CasExclusiveAdmission.{h,cpp}`. The code moves out of `Migrate.cpp`; it is not copied.

| Part | Lines in `Migrate.cpp` | Lives in |
|---|---|---|
| `GcPairs`, `SlotTokens`, `readPairs`, `gcOwnerThatMoved`, `checkPairs` | `:88-95`, `:426-455` | helper |
| `listSlotKeys`, `sridOf`, `decodeSlot`, `waitForNoLiveMember` (watch, fence, grace, check) | `:459-586` | helper |
| `forEachChangedSlot`, `checkUnchanged`, `recheck`, the grace default, `migrateGraceMs` | `:590-615`, `:926-932`, `:58`, `:1006-1011` | helper |
| Tool name and advice in `throwSlotChanged` and `throwGcMoved` | `:116-124` | a parameter of the helper |
| Probe M1, `requireNoGcHistory`, M3 to M9, the restart loop on a `gc/state` conflict | `:206-285`, `:364-383`, `:620-661` | migration |
| The expected GC pair after R4 is the tool's own lease | new | rebuild |
| An undecodable `gc/state` is compared by token; `readPairs` decodes today (`:430`) | new, only with option A | rebuild |

The CLI follows `programs/disks/CommandCaMigratePool.cpp:44-61`: the deferred pool open
(`programs/disks/DisksApp.cpp:629-632`, `CAS/ContentAddressedMetadataStorage.cpp:923-924`) and
`Pool::openForMigration` (`CAS/Pool/CasPool.cpp:669-691`), which mounts nothing and claims no slot.
The tool adds `requireGeneration4Pool` (`CAS/Pool/CasPool.h:1477`) and refuses a pool below reader generation 4.

**State checked at the commit.**

1. Every mount slot has the token R3 recorded. None appeared, none vanished.
2. `gc/hb` has the owner and `hb_seq` R3 recorded.
3. `gc/state` has the token of the tool's last write. The commit is conditional on it (`Gc.cpp:6287-6294`).

A writer cannot hide from check 1: a server writes its slot before any other object (`CAS/Pool/CasPool.cpp:659-664`),
and a fenced or released slot is reclaimed by a write (`CAS/Pool/CasServerRoot.h:244-262`). A GC actor cannot hide
from check 3: every round starts with a lease write (`Gc.cpp:6625-6630`), and a deposed leader stops its
destructive work at the next authority probe (`Gc.cpp:6544-6564`).

**Local object storage (CAS-498).** The `READONLY` refusal goes with the read-only requirement
(`programs/disks/CommandCaGcRebuild.cpp:44-48`): the deferred open needs no read-only disk. One limitation stays.
Local storage emulates conditional writes inside one process, with tokens taken from the file mtime
(`CAS/Backend/CasObjectStorageBackend.h:46-54`). So a second process is seen when a slot is read again, but two
tools at once, or a server started between R7 and the commit, are not excluded by the store.

| Case | On a store with conditional writes | Result |
|---|---|---|
| Tool B starts while A waits or rebuilds | B sees A's lease write as a moved GC pair in its grace; or B takes the lease and A's next write conflicts | at most one commit |
| Both pass the grace on one `gc/state` version | the take is conditional on that version | one wins, one refuses |
| Killed in R2 | some slots stay fenced; a server reclaims a fenced slot at start (`CasServerRoot.h:250-251`) | run again |
| Killed after R4 | `gc/state` keeps the old baseline with the tool's lease; runs and maybe a seal stay under `gc/gen/` | run again; a start is safe only when `gc/state` was readable before the run |

| Older build | Read from | Behaviour |
|---|---|---|
| 26.6, `7f385829bd3a` | `CAS/Formats/CasFormat.h:21`, `:66-70` at that commit | `G_BUILD` is 1 and a reader rejects a higher generation, so it cannot open a generation 4 pool. The tool refuses a pool below 4. No interaction |
| 26.8, `9455f4d53323` | `Gc::acquireOrRenewLease`, `CAS/Gc/CasGc.cpp:6127-6241` at that commit | owner 0 with `seq` 0 is claimed at once. Any other foreign lease, the tool's or "owner 0, `seq` > 0", is remembered at the first tick and taken with `seq + 1` at the second, when lease and heartbeat are frozen |
| 26.8 started during the run, or the stopped previous leader | same | its slot write is refused at R7; a late commit or a taken lease moves the token and the tool's next write conflicts |
| 26.8 after the run | format unchanged | reads the rebuilt seal and state, takes the lease after two ticks, folds at `seq + 1` |

## Lease and attempts {#lease-and-attempts}

**Take.** `Gc::rebuildBaseline` receives the `gc/state` object R4 read: bytes and token. The health check, the
take, every renewal and the commit are one chain of conditional writes from that token. The take replaces only
`lease`, with `{tool id, seq + 1}`; an absent state is created as today (`Gc.cpp:6601-6617`).
`acquireOrRenewLease(allow_steal = false)` and its refusal go (`Gc.cpp:5937-5946`).

**Why a held lease may be taken.** A live holder renews `seq` at every round and pulses `gc/hb`. A loop takes a
lease frozen between two ticks (`Gc.cpp:6659-6690`). The tool watched both for the whole grace, with every slot terminal.

**No give-back.** `giveBackRebuildLease` writes `GcLease{}` and so rewinds `seq` to 0 (`Gc.cpp:6705-6737`, `:6717`).
It goes, with `claimed_never_held` (`Gc.cpp:5949-5953`, `CAS/Gc/CasGc.h:808-811`). A lease left with the tool's
identity is taken by a loop after two ticks, or by the next tool run. A killed tool leaves the same state.

**Attempts.** Before each flush the tool renews its lease (`Gc.cpp:6625-6630`) and uses the new `lease.seq` as
the attempt. Today a flush counts per shard from 1 (`Gc.cpp:6064`) while a fold uses `lease.seq` (`Gc.cpp:2730-2735`).
The seal takes the last attempt; an empty pool uses the `seq` of the take.

| Claim | Reason |
|---|---|
| No key of a rebuild exists before it writes | its generation is one above every listed one (`Gc.cpp:6022-6043`), from a cold `LIST` |
| A later round cannot reuse an attempt | it folds at `lease.seq` after its own bump, above every `seq` the tool reserved in `gc/state` before writing |
| Divergent bytes still fail closed | `putDeterministicArtifact` (`InDegree.cpp:458-481`) is unchanged |

**Renewal is not a heartbeat.** Nothing reads the lease while every server is stopped, and a started server is
refused by its slot at R7 whether or not its loop took the lease. So the tool sends no `gc/hb` pulse.

**Debris of a stopped run.** Runs, a seal and a statistics object under `gc/gen/<G>/attempt/<seq>/` are removed
by the wholesale prune when `G` falls behind `gc_snapshot_generations_to_keep` (`Gc.cpp:5171-5180`). The lease
goes to the next loop or tool run, a fenced slot to its server.

**The false verdict.** `this pool must be recreated` at `Gc.cpp:2036-2044` fires when `gc/state` names no seal,
`gc/gen/` holds objects and none is a seal. That is a never-sealed pool after a stopped run. Holds live only in
seals (`Gc.cpp:5864-5869`), so a pool without a seal has no hold to lose.

| Found | Class | Behaviour |
|---|---|---|
| A generation with objects and no seal | own debris, or a stopped round, or a partial prune | ignored (`Gc.cpp:1978-1985`) |
| No seal anywhere, `gc/state` decodes at generation 0 | own debris on a never-sealed pool | proceed with no hold: the fix |
| No seal anywhere, `gc/state` absent or undecodable | not told apart from a pool that lost every seal | decided in [damaged `gc/state`](#damaged-gc-state) |
| A seal `gc/state` names is missing or undecodable; the newest listed seal is undecodable; a seal above the listed maximum | foreign damage | refuse, unchanged |

## Damaged `gc/state` (CAS-141) {#damaged-gc-state}

**Owner decision.** Today garbage in `gc/state` survives the first decode (`Gc.cpp:5795-5806`) and throws
`CORRUPTED_DATA` in the lease step (`Gc.cpp:6619`). A newer format version is rethrown and never replaced (`:5803-5804`).

| | A: as absent, under exclusive admission | B: refuse until a recovery witness exists (CAS-44) |
|---|---|---|
| What | holds come from the newest seal a cold `LIST` shows (`Gc.cpp:5883-5917`); the commit replaces the garbage | a point-readable record of the adopted seal, outside the pruned prefix; until then the tool refuses |
| Cost | about 1.5 days | a format addition, 7.5 to 11.5 days by the task's estimate; the pool is recreated meanwhile |
| Residual | an unadopted newer seal is chosen; a `LIST` that omits every seal of a pruned pool reads as never sealed (`Gc.cpp:2025-2030`) | none for holds |

**The residual of A, concretely.** A leader that wrote its seal and died before its commit leaves the newest seal
unadopted, and the rebuild carries the holds of that seal. A hold it adds only delays a table. A hold it cleared
on a wrong read is lost; the next fold then sees a clean end where a ref log record vanished, and blobs named
only above that record can be condemned.

**How likely.** It needs three faults together: a store that hid a durable ref log record, a lost or damaged
`gc/state`, and a newest seal that is unadopted and cleared that hold. The first is outside the supported model.
The seal of a stopped tool run is harmless: it copies holds verbatim (`Gc.cpp:6173-6181`).

**Recommendation: A.** The cold `LIST` is trusted by rule, the output prints `adopted_gc_generation` and
`is_baseline_absent`, and B leaves "recreate the pool" as the only repair for weeks. Under A the tool writes no
`gc/state` before the commit when the state is undecodable, so a stopped run keeps regular rounds failing closed.
Its attempts then count from 1 in the fresh generation, where no round can fold before the commit.

## Effect on pool state {#effect-on-pool-state}

| Object | Before | After | Code |
|---|---|---|---|
| Edges | runs of the adopted seal | recomputed from committed refs and unfinished parts of every `Live` and `Removing` life | `Gc.cpp:6133-6165` |
| Condemned rows | in the runs | all dropped; the summaries are empty | `Gc.cpp:6264-6265` |
| Deletion intents | one per condemned blob | kept; `intent_sweep_cursor` is reset and the sweep meets each again | `Gc.cpp:6286`, `:4426-4451` |
| Holds, frontier | in the adopted seal | carried verbatim, with `retry_count` | `Gc.cpp:6173-6181` |
| `Creating` life | catalog row, no fold row | no row; the next fold starts it | `Gc.cpp:267-268` |
| `Removing` life with its removal record | waits for a fold | cleanup evidence written; the next round drains the row | `Gc.cpp:6187-6188` |
| `Removing` life without the record | same | stays `Removing` | `gtest_cas_gc_rebuild.cpp:1558` |
| Unfinished part, readable manifest | counted by the fold | counted | `Gc.cpp:6150-6164` |
| Unfinished part, unreadable manifest | the fold holds the table | refusal, kept | `Gc.cpp:6154-6162` |
| Unowned manifest of a build above the floor | no edges | `+1` edges, over-protected | `Gc.cpp:6197-6222` |
| Mount slots | live, released or fenced | silent ones fenced at R2. The call at `Gc.cpp:6255-6257` fences nothing and goes | `CAS/Pool/CasServerRoot.h:454-456` |
| Sweep cursors | positions | reset; the orphan sweep starts at the next round | `Gc.cpp:6283-6284` |
| Statistics object | of the old seal | written for the rebuilt seal | below |
| `gc/state` | old round, generation, lease | round and generation above every listed one; lease of the tool | `Gc.cpp:6244`, `:6275-6278` |

**Unfinished part with an unreadable manifest: keep the refusal.** Its record is below the rebuilt cursor and its
promote emits no edge (`Gc.cpp:6147-6149`), so a baseline without it undercounts a part that may still commit.
A stopped writer cannot fix it. The advice becomes: start the owning server, let its mount recovery remove the
stale unfinished part, stop it, run again.

**Statistics.**

- The last flush of a shard passes `out_retired` and yields `blobs_referenced` and `blob_references` of the whole
  shard (`InDegree.cpp:874-878`). A shard without a flush is a known zero (`NoRun`, `CAS/Gc/CasGcStatistics.h:22`).
- The head takes the namespace counts from the catalog cut, `blobs_condemned` 0, round, time and ids, as `Gc.cpp:1097-1136`.
- The object is written after the seal and before the commit at `foldStatsKey(generation, attempt)`, bound by
  `foldSealChecksum` (`CasGcStatistics.h:12-14`, `:42-43`). The tail of `writePoolStatistics` (`Gc.cpp:5389-5422`)
  becomes a function both callers use, and `forgetStatistics` at `Gc.cpp:6298` goes.
- A failed write is not fatal, as in a round; the report line then says `is_statistics_written=0`. The next
  round reads the object as its parent (`Gc.cpp:5344-5355`) and keeps the line of every carried shard.
- Nothing blocks the later stage. The format reserves the life section (`CAS/Formats/CasFoldStatsFormat.h:17-20`)
  and the rebuild reads every owned manifest per life. Payload bytes need a size in `BlobDelta`, pinned at 64
  bytes (`CAS/Gc/CasBlobInDegree.h:307-309`).

## Leaks {#leaks}

| Class | Reclaimed by | When |
|---|---|---|
| Blob with a dropped pending row and an intent | the intent sweep adopts the intent at zero edges after a `HEAD` (`InDegree.cpp:886-887`) | one page of 999 keys per round (`CAS/Pool/CasPool.h:97`), then the usual rounds |
| Manifest and blobs of a part removed by a record the replay passed | the orphan sweep nominates the manifest and retires its exact edges (`Sweep.cpp:1013-1022`); a retirement is a touch, so a blob at zero is condemned (`InDegree.cpp:990-996`, `:883-884`) | the sweep starts at the first round (`CAS/Gc/CasOrphanManifestSweepSchedule.cpp:20`); 1,000 keys and 100 nominations per round (`CasPool.h:94`, `:98`); hourly after a full pass |
| Same, in a live table | as above, once the table's cursor is in a later writer epoch than the build (`Sweep.cpp:495-500`) | after the table's first folded write of the restarted server |
| Last manifest and blob of a table dropped before the rebuild | as above without the premise: the catalog row is gone after the drain (`Sweep.cpp:935`) | first sweep pass after the row drains |
| Unowned manifest counted with `+1` edges | the same sweep, once the restart raises the writer epoch (`Sweep.cpp:542-543`) | first sweep pass |
| Blob with no edge, no row, no intent and no manifest | nothing; `cas-fsck` reports `unaccounted` | never |

**The reported leak of a dropped table is a fixture artifact, by reading.** The gtest writes to the namespace
`00/dropped@cas@` on a pool whose server root is `test` (`gtest_cas_gc_rebuild.cpp:1416`, `cas_test_helpers.h:1303`).
The floor lookup tries the mount slot of root `00`, finds none and answers "not eligible" (`Sweep.cpp:36-58`,
`:537-540`). So the rebuild counts the manifest as unowned and alive (`Gc.cpp:6211-6217`), and the sweep never
takes it (`Sweep.cpp:790-795`).

**Prediction.** Under the pool's own root both objects are reclaimed as without a rebuild: test 14. If it fails,
the fourth row is wrong and the fix becomes an owner decision.

**Two notes.** The stale-edge class is empty under exclusivity: it needs a writer that deletes its own staged
manifest after the rebuild counted it (`CAS/Pool/CasPartWriteTxn.cpp:1368-1396`). The "never" class needs a
condemned row without an intent whose manifest is gone, a row that waits for `cas_gc_round_intent_create_budget`,
unbounded by default: [open point 2](#open-points).

## Speed {#speed}

| Read | Where | Primitive |
|---|---|---|
| Owned manifests of a life | before the loops at `Gc.cpp:6133` and `:6150`: hint keys while `pending` is below `window` | `GcReadAhead::hintRead`, `takeRead` (`CAS/Gc/CasGcReadAhead.h:89-92`, `:150`); `foldManifestEdges` takes from it already (`Gc.cpp:1755`) |
| Ref chain of a life | a reader passed to `recoverRefTableDetailedFromAuthority` at `Gc.cpp:6118` | `ReadAheadKeyReader` (`CAS/Gc/CasGcKeyReader.h:10`), as `Sweep.cpp:714-720` |
| Unowned manifests | collect a `LIST` page, hint, take (`Gc.cpp:6201-6221`) | same |

Example: 1,000 tables, 400,000 manifests, 10 million blobs and edges, 50 ref logs above each checkpoint.
Assumed: 15 ms per `GET`, 50 ms per `LIST` page.

| Part | Requests | Serial today | Read-ahead, `cas_gc_io_concurrency` = 48 |
|---|---|---|---|
| Manifests | 400,000 `GET` | 100 min | 2.1 min |
| Chains, 55 per table | 55,000 `GET` | 14 min | 0.3 min |
| Checkpoints | 1,000 `GET` | read ahead already (`Gc.cpp:1877`) | seconds |
| `LIST` pages | about 1,500 | 1.3 min | 1.3 min |
| Flushes, 2 at `gc_shards` = 1 | about 0.5 GB of runs | about 1 min | about 1 min |
| Admission | | 2 to 3 min | 2 to 3 min |
| Total downtime | | about 2 hours | about 8 minutes |

- Memory: `min(edges, gc_shards × 8,000,000) × 64` bytes of deltas (`Gc.cpp:6044-6050`, `:6075`), 640 MB here.
  Plus one key per owned manifest (`Gc.cpp:6085`), about 60 MB, and at most 192 pending bodies.
- **In this change, as its own commit.** The procedure turns read time into downtime, so the serial form is not
  usable on a large pool. The commit is independent and can slip without touching correctness.

## Not built {#not-built}

| Item | Why |
|---|---|
| Online rebuild | needs a tested proof against writers and a heartbeat; no measured need |
| Pool-wide restart block | stopped servers and fenced slots are sufficient; the rechecks report a start |
| Lock file on local storage | a new mechanism for one process on one host |
| Give-back, or a release to owner 0 | saves one GC interval after start; a rewind caused the attempt collision |
| Carrying condemned rows | no measured residue yet |
| Skipping edges of every unowned manifest | all are dead under exclusivity, but the sweep retires them already |

## Tests {#tests}

Fixtures: `InMemoryBackend`, `CountingBackend`, `GetHookBackend` and `openPoolForTest` (`cas_test_helpers.h:2141`,
`:2507`, `:1299`); `Fixture` and `MigrationBackend` (`gtest_cas_migrate_pool.cpp:351`, `:95`); `CASMigratePoolCli`
(`gtest_cas_migrate_pool_cli.cpp:75`); `Scenario` of `gtest_cas_gc_pool_statistics.cpp`.

| № | Test | Expects | Replaces |
|---|---|---|---|
| 1 | `CASMigratePool.*`, unchanged | the extraction changes no behaviour | |
| 2 | A slot renews during the watch; a silent slot | refusal with no GC write; fenced, then rebuilt | |
| 3 | Rounds by `Gc` A, rebuild by identity B | performed | `LeaseConflictRefuses` (`gtest_cas_gc_rebuild.cpp:645`), inverted |
| 4 | The lease pair or `gc/hb` moves in the grace | refusal, no write | |
| 5 | `gc/state` rewritten between take and commit: late commit, second tool, taken lease | `Conflict`, no baseline, `seq` not lower | the give-back tests (`:1059`, `:1101`, `:1220`, `:1271`) |
| 6 | `setRebuildEdgeBudgetForTest(1)`, a run refused at the commit, then a round by `Gc` C | the round commits; no key is written twice | CAS-142 criterion 3 |
| 7 | A run stopped after its first flush: pool with history; never-sealed pool | the next run performs; a round follows; no `must be recreated` | |
| 8 | Named seal missing; seal above the listed maximum | still refuse | existing |
| 9 | Garbage `gc/state` (option A) | a round before throws `CORRUPTED_DATA`; the rebuild performs; a round by another `Gc` commits; a stopped run leaves the garbage | `UndecodableStateRefusalNamesTheDecodeError` (`:737`) |
| 10 | Newer state version | rethrown, never replaced | `NewerStateVersionIsNotUndecodable` (`:786`), kept |
| 11 | A slot appears between take and commit | refusal at the recheck | |
| 12 | A record appended to a life after its replay; the commit lands | the next round folds it; the blob stays | |
| 13 | A life born after the catalog cut; the commit lands | the next round folds it from its first record | |
| 14 | Dropped table under the pool's root, manifests and blobs compared | both reclaimed as without a rebuild | the exclusion at `:1444` |
| 15 | Statistics | object bound to the seal; totals set; a round by another `Gc` keeps the counts | `RebuildLeavesStatisticsUnknown` (`gtest_cas_gc_pool_statistics.cpp:931`), inverted |
| 16 | Read-ahead on `CountingBackend` | same requests, more than one in flight | |
| 17 | CLI on a writable local store | completes; an interactive run is refused | CAS-498 criterion 2 |
| 18 | Output line per outcome | the fields of `rebuildReportFields` | the SQL part of `gtest_cas_command_output.cpp` |

The other `CASGCRebuild.*` tests move to one helper that admits with a zero grace and a fresh identity, so none
rebuilds with the `Gc` that ran the rounds. Deleted: `KilledRebuildIsNotUndecodableSeal` (`:1334`) and
`KilledRebuildGivesBackClaimedLease` (`:1294`), since no query can stop a tool;
`CASForget.GcRebuildInFlightSerializesForget` (`gtest_cas_forget.cpp:577`); `05011_cas_gc_rebuild_access.sh`.

**Integration: one test, 45 s.** It replaces `test_gc_rebuild_force_on_a_pool_with_gc_history`
(`tests/integration/test_cas_cross_table_copy_gc/test.py:604-656`), with `cas_gc_interval_sec` 1 and a 1 s renew period.

1. Insert, wait for one finished round, take the row hash: 10 s.
2. Server running: the tool refuses with the slot line and exit code 1: 10 s.
3. Stop the node; `cas-gc-rebuild --force --grace-seconds 1` exits 0: 10 s.
4. Start; wait for a `RoundFinish` row with `Ok`; `SYSTEM CAS FSCK` is clean; the row hash is equal: 15 s.

**Soak card (CAS-145, re-scoped).** A pool with history: inserts, merges, drops, moves between tables. Stop it by
the procedure, rebuild with `--force`, start, run to the GC fixpoint. Report count and bytes of `stale-edge`,
`unaccounted`, orphan manifests and waiting intents against a control pool. No hand-edited `gc/state`: a user
cannot reach that, and tests 7 and 9 cover it.

## Work split {#work-split}

| № | Commit | Product files | Test files | Days | Reviewed alone |
|---|---|---|---|---|---|
| 1 | Extract the admission helper | `CasExclusiveAdmission.{h,cpp}`, `Migrate.cpp` | none (test 1) | 1 | yes |
| 2 | Take on the checked state, attempts from `lease.seq`, no give-back, the debris verdict | `Gc.cpp`, `CasGc.h` | `gtest_cas_gc_rebuild.cpp` and about 12 gtest files that call `rebuildBaseline` | 3 | yes |
| 3 | CLI: deferred open, admission, generation check, output lines | `CommandCaGcRebuild.cpp`, `DisksApp.cpp` | CLI gtest, integration test | 2 | after 1, 2 |
| 4 | Remove the SQL command | `ASTSystemQuery.{h,cpp}`, `ParserSystemQuery.cpp`, `InterpreterSystemQuery.{h,cpp}`, `AccessType.h`, `ContentAddressedMetadataStorage.{h,cpp}` | `05011`, `01271` (line 175), `05016`, `05019`, `gtest_cas_forget.cpp`, `gtest_cas_command_output.cpp` | 1 | after 3 |
| 5 | Undecodable `gc/state` as absent, if option A | `Gc.cpp`, `CasExclusiveAdmission.cpp` | test 9 | 1.5 | after 2 |
| 6 | Statistics object | `Gc.cpp` | test 15 | 1 | yes |
| 7 | Read-ahead | `Gc.cpp` | test 16 | 1 | yes |
| 8 | Docs | `garbage-collection.md`, `debugging.md`, `configuration.md`, `migration.md`, `monitoring.md`, `cas_log.md`, `system.mdx`, `storing-data.mdx`, `README.md` | | 1 | with 3, 4 |
| 9 | Soak card | none | card | 3 and a stand | after 3 |

- Commit 4 also drops the wording that names a read-only disk for `cas-gc-rebuild` (`Migrate.cpp:55-56`, `:649-657`).
- `CasLogEventType::GCStateRebuild` stays for rows of older servers; `cas_log.md` says no server writes it now.
- Gates per commit, on the exact tree: the `CAS*` gtest gate, ASan for the touched suites, the fast test, the
  style check, and the integration suites `test_cas_cross_table_copy_gc` and `test_cas_drop_pool_member`.

## Open points for the owner {#open-points}

| № | Question | Options and consequence | Recommendation |
|---|---|---|---|
| 1 | Undecodable or absent `gc/state` | A: rebuild from a cold `LIST`; residual in [its section](#damaged-gc-state). B: refuse until CAS-44; the pool is recreated meanwhile | A |
| 2 | Dropped condemned rows | Accept: deletion restarts through the intent sweep, and a row without an intent leaks its blob. Or carry: an intent per prior row, read as `Migrate.cpp:664-721` reads them; about 2 days | accept; decide from the soak card's `unaccounted` |
| 3 | Local object storage | Document the limitation. Or a lock file in the pool directory: about 1 day and one more mechanism | document |
| 4 | Pool below generation 4 with a lost `gc/state` | Keep the tool at generation 4: `cas-migrate-pool` still points to the old build's rebuild, which refuses a held lease. Or accept generation 3: marker rules return to this code | keep at 4 |

## Differences from the task texts {#differences}

| Text | At this head |
|---|---|
| CAS-506: an unreadable manifest of an unfinished part refuses with `CORRUPTED_DATA` | a returned refusal, no exception (`Gc.cpp:6154-6162`); the CLI wraps it in `BAD_ARGUMENTS` (`CommandCaGcRebuild.cpp:58-61`) |
| Comment of `RebuildFinishesTheRemovalOfADroppedTable`: a rebuild does not reclaim the dropped part's manifest and blob | true only for a namespace without a mount slot: [leaks](#leaks) |
| CAS-142: release without rewinding the sequence | simpler: no release at all |
| CAS-506: a mention to remove in `05823` | `05823_cas_gc_run_columns.sh` does not mention the rebuild |
| CAS-145 criteria 1 and 2: delete or damage `gc/state` by hand in a soak card | external deletion; moved to gtests |
| CAS-144: the SQL command holds the live GC lease | it mints an identity and is refused (`CAS/ContentAddressedMetadataStorage.cpp:732-736`) |

## Not verified {#not-verified}

- Nothing was built or run. Every claim is from reading, including the prediction of test 14.
- That a `Gc` works on a pool from `Pool::openForMigration`: `drainCompletedRemoving`, `probeCreatorSlot` and the
  floor lookups were not traced for an assumption of a mounted pool.
- That mount recovery removes a stale unfinished part whose manifest is absent; the refusal text says so.
- The 26.6 gate: read from the comments of `CasFormat.h` at that commit, not from its decoder.
- What a regular round does at generation 0 on a pool with history, when a server starts after a stopped run over
  an absent `gc/state`. The procedure forbids that start.
- `system.cas_log` from the tool: `DisksApp.cpp` initializes no system logs, and the sink asks per event
  (`CAS/ContentAddressedMetadataStorage.cpp:620-627`). Not run.
- The orphan sweep's premise for a manifest in an idle table after the restart (`Sweep.cpp:495-500`).
- Latencies and the flush time in [speed](#speed) are assumed. No TLA model covers the rebuild.
- Line numbers in CAS-141 and CAS-142 are older; the lines here are of `330d601f1ad0`.
