codex
# Design review — CAS review findings follow-up

**Verdict: REWORK**

The design addresses both blocking cases from PR 3144, and carrying condemned rows from an adopted seal is a promising solution to the planned-rebuild leak. I would not approve the specification for implementation yet. The main problems are the remaining consequential fallbacks, an incomplete safety argument for carried rows, the consequences of changing shared error classifications, and several monitoring changes that do not achieve the stated goals.

I reviewed the specification, its three fact files, the supplied review comments and retrospective, and the relevant source at `87a4515908ab`. All findings below concern the **design**, including places where its supporting facts are incorrect or incomplete.

Source paths below are relative to the repository. `CA/` denotes `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. Specification line numbers refer to `2026-12-21-cas-review-findings-followup-design.md`.

## 1. Coverage of the original review comments

| PR | Review comment | Spec item | Verdict |
|---|---|---|---|
| 3122 | Practical queries for slow inserts, S3 latency and retries | C5, already-done paragraph | Already substantially addressed in the pinned tree. |
| 3122 | Deduplication efficiency and GC progress | C5 | Addressed. Existing coverage is partial, so the additions should have specific diagnostic purposes. |
| 3122 | Limitations of `system.cas_log`, including a slow first-attempt `HEAD` | None explicit | Partial. `debugging.md:278,296` already gives the essential information. Record this disposition explicitly. |
| 3122 | Queries referencing obsolete columns | Already-done paragraph | Addressed by the census in `FACTS2.md` D5. |
| 3122 | Duplicate `diskSnapshot` traversal | Already-done paragraph | Already fixed by PR 3167. |
| 3122 | Whether [clickhouse-regression PR 188](https://github.com/Altinity/clickhouse-regression/pull/188) merges first | — | **Missed.** Record the dependency's disposition or explicitly exclude historical merge sequencing. |
| 3133 | Pools combined in leader, last-good-GC and fsck panels | B2 | Partial. The reviewed dashboard aggregations already separate installations. B2 addresses a related native-alert problem and misses several corresponding rules. |
| 3144 | Invalid store incarnation classified as malformed ref-log bytes | A1 | Addressed in principle. Error classification needs revision. |
| 3144 | Unsupported epoch-head format converted to `Hold` | A1 | Addressed, including the correct cross-epoch regression case. |
| 3144 | Preserve adopted generation and cursor on failure | A1 | Addressed, with an incorrect additional assertion about the `gc/state` token. |
| 3144 | Outstanding candidates during planned rebuild | A2 | Stronger solution proposed than requested. Safety and failure policy remain unresolved. |
| 3144 | `START` prevents `STOP` from signalling cancellation | A3 | Addresses the reported interleaving. The restart race needs a stronger specification. |
| 3144 | SQL `argMax` skips unknown newest values | B1 | Addressed at the identified inventory sites. Other generation-selection queries remain. |
| 3144 | PromQL selects generation across disks | Already-done paragraph, B2 | Dashboard issue already fixed. Alert siblings remain incompletely covered. |
| 3144 | Queued requests coalesce and `STOP` can silently discard them | A4, C7 | Partial. Missing terminal outcomes and an incomplete logging contract. |
| 3144 | `is_leader` can be zero everywhere while a lease exists | C8 | Addressed in principle. The operator procedure and sibling messages need specification. |
| 3144 | Move `owners_at_cursor` | A5 | Addressed and safe. |
| 3144 | Replace timestamp overlap margin with synchronization | A5 | Addressed in principle. Specify the exact synchronization point and release discipline. |
| 3165 | Exercise both S3 client profiles in the missing-key `HEAD` test | C1 | Addressed. |
| 3165 | Correct description of full versus scoped fsck | — | **Missed.** Historical PR-description correction, reasonably excluded from product work if recorded explicitly. |
| 3166 | Missing statistics disk disappears while another disk is green | B3 | Partial. The new tile does not correct the reviewed panel itself. |
| 3166 | Disable datasource extrapolation for rejected inserts | B4 | Addressed, including appropriate counter and log-count siblings. |
| 3174 | Relax first-attempt failure only if it becomes a CI flake | C2 | **Incorrect disposition.** The design makes the change unconditional without evidence of a flake or a way to verify the retry. |
| 3174 | Mention that proxy reset closes every incomplete paced request | — | **Missed.** Historical description note. |
| 3174 | Remove the margin from merge, mutation and move controls separately | C4 | Technically addressed. The proposed PR grouping disregards the requested separation. |
| 3174 | Match the actual resume failure message | C3 | Addressed. |

The introductory claim that this PR closes all the open comments is premature.

## 2. Numbered findings

### 1. Blocker — DESIGN — A1, Goals and Anti-goals

**The retained chain-end policy still commits durable state when replay evidence is insufficient.**

Evidence: spec lines 17–18, 35–40 and 50–69. `Gc/CasGc.cpp:6745–6757,6764–6775,6805–6820,7423–7460,7539–7558`.

The table combines three materially different situations:

- An unsupported representation that another build may understand.
- A failure to establish the same history from two observations.
- Irrecoverable historical damage for which an operator explicitly wants a new baseline.

Only the last is a plausible justification for deliberately abandoning removal history. Even there, moving the cursor and committing a replacement generation is consequential. Logging a warning does not make that action fail closed.

The assertion that every retained case will read the same bytes on retry is false. A held namespace can recover. A missing manifest can become readable again. A changed checkpoint can provide a different recovery base. An end mismatch is an observation about two walks, not a diagnosis of bad bytes.

`FORCE` currently authorizes replacement of readable state. It does not distinguish an ordinary statistics initialization from permission to abandon removal history.

**Change the spec:** Define a normal planned rebuild that fails before adoption whenever an adopted cursor cannot be reconstructed reliably. Specify separately the operator-authorized repair semantics for irreversible damage, including the precise evidence required, consequences, and diagnostics. Do not retain an automatic consequential fallback merely because the previous implementation had it.

If introducing distinct repair semantics is outside this PR, keep the known limitation and explicitly seek an owner decision before declaring A1 complete.

### 2. Major — FACT — A1 cause table

**The cause table is neither exhaustive nor accurate about today's behavior.**

Spec lines 53–69. The following is the corrected control-flow census.

| Cause or exit | Evidence | Current behavior |
|---|---|---|
| Missing checkpoint or missing `life_epoch` on an admitted life | `Pool/CasRefCkpt.cpp:20–30`, `Gc/CasGc.cpp:7382–7384` | Recovery throws before reaching the supposed chain-end branch. |
| No `life_epoch` inside `ownerChangesAbove` | `Gc/CasGc.cpp:6745–6749` | Returns `nullopt` defensively. Unreachable through successful grounding today. |
| Unsupported or malformed checkpoint | `Gc/CasGc.cpp:2727–2738,7361–7364` | Refuses the rebuild. The checkpoint catch also loses the original exception classification. |
| Checkpoint moves during authoritative recovery | `Gc/CasGc.cpp:7373–7412` | Bounded restart, then retry-later or failure. |
| Cursor below a same-epoch snapshot | `Pool/CasRefProtocol.cpp:1108–1115` | Ordinary successor without reading the cursor. An absent cursor here is normal. |
| Absent cursor at or above the snapshot, or unreadable epoch head | `Pool/CasRefProtocol.cpp:1092–1120` | `Hold`, then chain end in the rebuild. |
| Head without backlink or backlink below cursor | `Pool/CasRefProtocol.cpp:1121–1132` | `Hold`, then chain end. |
| Unrepresentable successor, invalid transition or link | `Pool/CasRefProtocol.cpp:84–126,1084–1089` | Throws `CORRUPTED_DATA`, caught by `ownerChangesAbove`. |
| Missing record below the fixed end, missing frontier record, impossible frontier crossing, chain past fixed end | `Pool/CasRefProtocol.cpp:965–985,1008–1016` | Structural exception, then chain end. These are not all decoder errors. |
| Terminal at cursor with matching replay | `Gc/CasGc.cpp:6769–6775` | Success with empty changes. |
| Terminal mismatch or walk-end mismatch | `Gc/CasGc.cpp:6773–6774,6805–6810` | Chain end. |
| Invalid reconstructed owner count | `Gc/CasGc.cpp:7443–7454` | Chain end. |
| Missing committed manifest at chain end, including a committed owner added after the cursor | `Gc/CasGc.cpp:6871–6877,7517–7523` | Refusal. |
| Missing precommit manifest counted at the cut | `Gc/CasGc.cpp:6879–6886,7525–7537` | Refusal. |
| Precommit added after the cursor and still unfinished | `Gc/CasGc.cpp:6881–6883` | Not included in the manifest read plan. |
| Missing manifest of a removed committed owner | `Gc/CasGc.cpp:7539–7544` | Chain end. |
| Missing manifest of a removed precommit only | Same site | Skipped, cursor retained. |
| Malformed manifest with role `RemovedAfterCursor` | `Gc/CasGc.cpp:7494–7508` | Chain end for accepted malformed codes, except `UNKNOWN_FORMAT_VERSION`. |
| Malformed manifest of another role | Same site | Exception propagates. |
| Pool algorithm admission failure | `Gc/CasGc.cpp:2578–2595,7510–7513` | Exception propagates outside the manifest fallback catch. |
| Adopted held life, listed seal, no adopted seal | `Gc/CasGc.cpp:7431–7460,7575–7595` | Chain-end reconstruction, with conditional logging and carry-forward of unresolved holds. |

The `walkRefChain` success end, matching terminal end, zero cursor, and ordinary successor paths should also be stated in the success contract.

The case of the absent removed precommit is particularly important. `CASGCRebuild.RemovedPrecommitThatNeverActivatedKeepsItsTableAtTheCursor` already pins the opposite of the proposed table's generic absent-manifest row.

**Change the spec:** Replace the table with separate recovery, cursor-resolution, window-validation, and manifest-role tables. Mark defensive unreachable branches. Do not describe structural failures as decoder exceptions.

### 3. Major — DESIGN — A1 and A2 failure handling

**The design still relies on error codes as proof of where an exception originated.**

Spec lines 73–83, 94–102 and 158–164.

The relevant exception census is as follows.

| Error or outcome | Throw site or source | Required disposition |
|---|---|---|
| Invalid incarnation | `Backend/CasRequests.cpp:413–419`, called from `:775,786,802` | Propagate as invalid store answer. |
| Missing emulated token on observation | `Backend/CasObjectStorageBackend.cpp:535–542` | Propagate. Preserve the separate `CAS_WRITE_UNATTRIBUTED` write case. |
| Unsupported header or mandatory key | `Formats/CasFormat.cpp:107–111`, `Formats/CasTextFormat.cpp:338` | Propagate compatibility failure through every rebuild path. |
| Unknown wire word | `Primitives/CasEnumWireTable.h:64–69` | Explicit compatibility policy by affected reader. |
| Unknown algorithm byte in a run | `Formats/CasRecordStreamFormat.cpp:70–75,91–99` | Currently `CORRUPTED_DATA`. A1's word change does not cover it. |
| Malformed text, escape or depth | `Formats/CasTextFormat.cpp:148–165`, `Backend/CasRequests.h:69–76` | Distinguish the three code families and their actual catch behavior. |
| Invalid record shape, transition, successor or manifest identity | `Formats/CasRefLogFormat.cpp:236–298`, `Pool/CasRefProtocol.cpp:84–126,936,815`, `Gc/CasGc.cpp:2554–2564` | Attribute to the exact record and distinguish structural inconsistency from unsupported format. |
| Stream truncation or excessive line length | `Formats/CasTextFormat.cpp:374–391` | A stream that ends early requires an explicit policy before discarding the shard's rows. |
| Query-stored cause, stop, memory limit or other operational failure | `Gc/CasBlobInDegree.cpp:212`, `Tools/CasFsck.cpp:52–57`, `Gc/CasGc.cpp:6954–6982` | Propagate, retaining the original failure. |

`AdoptedRunReader` intertwines store streaming and decoding. Its reporting mode catches `CORRUPTED_DATA`, except a stored query cause, at `Gc/CasBlobInDegree.cpp:212–216`. It does not convert every malformed parse code into a refusal. A stream refill failure and a decoder failure are not intrinsically distinguishable by testing that code.

There are also exceptions outside the claimed global guarantee. Statistics failures are deliberately absorbed by `Gc::tryStatisticsStep` at `CasGc.cpp:6233–6249`, and discarded speculative reads explicitly ignore their exceptions at `CasGcReadAhead.cpp:188–204`.

**Change the spec:** Scope the guarantee to required reconstruction evidence. Require source attribution at the read/decode boundary, including the adopted-run stream. State exactly which exceptional outcomes may result in adoption, and why. Preserve the existing deliberate best-effort statistics contract separately.

### 4. Major — DESIGN — A1 store error code

**Adding a branch to `classifyReadFault` alone changes write and recovery behavior.**

`Backend/CasRequests.cpp:257–261,322–338` classifies `CORRUPTED_DATA` as a deterministic local failure. Simply introducing a new code makes it a store answer under `isStoreAnswer`.

That affects more than read retries.

| Caller | Consequence if the new code becomes a store answer |
|---|---|
| `classifyReadFault`, `CasRequests.cpp:660–673` | Retries unless explicitly excluded. |
| Write settlement, `CasRequests.cpp:1253–1286` | A failed observation can become `NotObserved` instead of propagating immediately. |
| `classifyWriteFailure`, `CasRequests.cpp:1514–1537` | A formerly local exception can become an ambiguous write. |
| Emulated conditional write/delete, `CasObjectStorageBackend.cpp:843,943` | `emuObserveToken` is reachable while validating a write or delete condition. |
| Sentinel probes, `CasObjectStorageBackend.cpp:746–770` | A failure can become `Indeterminate`. |
| Catalog recovery, `Pool/CasRefCatalog.cpp:301,666` | `isLocalFault` changes which unresolved outcomes are handled. |
| Ref recovery, `Pool/CasRefProtocol.cpp:135–145,1259`, `Pool/CasRefLedger.cpp:1241,1299,1440` | Can change checkpoint revalidation and restart behavior. |
| Scheduler, `Gc/CasGcScheduler.cpp:52–65,908–915` | The new code remains non-transient by omission, with leadership cleared on a failed scheduled rebuild. |
| Exception logging, `src/Common/Exception.cpp:312–326` | Loses automatic error-level logging for an otherwise unlogged `CORRUPTED_DATA` exception. |

The existing tests `gtest_cas_requests.cpp:739–752` and `gtest_cas_backend_generation.cpp:925–946` explicitly pin the old code.

The four publish-side sites can already be decided. `CasBackend.h:164,193` describe payload hash and size failures. `CasObjectStorageBackend.cpp:869` and `src/Disks/tests/gtest_cas_in_memory_backend.cpp:201` describe a payload source returning no reader. All four should keep their current classifications.

**Change the spec:** Specify that invalid incarnation failures preserve deterministic propagation throughout the request machinery, including settlement and emulated conditional operations. Decide the publish sites now. Add code-pinning, retry-count, write-settlement, recovery, fsck and logging tests. Explain why a shared `ErrorCodes.cpp` edit is preferable to a CAS-local distinction.

### 5. Major — DESIGN — A1 wire-enum change

**Changing every unknown enum word to `UNKNOWN_FORMAT_VERSION` is substantially broader than the defect.**

Spec lines 82–83 and 102 defer the impact analysis until planning. The pinned tree demonstrates observable differences already.

| Consumer | Effect |
|---|---|
| Ref-log intake, `Gc/CasGc.cpp:4402–4420` | Holds on either code. |
| Folded manifest, `Gc/CasGc.cpp:2541–2557,4487` | A decode exception escapes the manifest fold. The claim that the fold holds on both codes is too broad. |
| Orphan manifest sweep, `Gc/CasOrphanManifestSweep.cpp:966–985` | Retains and counts an undecodable manifest under either code. |
| fsck ref stream, `Tools/CasFsck.cpp:555–561` | Changes a chain-broken finding to unchecked. |
| fsck seal and run checks, `Tools/CasFsck.cpp:834–843`, `Gc/CasBlobInDegree.cpp:212` | A version exception propagates instead of being reported as a corrupt shard or seal. |
| Manifest query reader, `Pool/CasManifestReader.cpp:101–112` | Stops emitting `ManifestInvalid` for that error. |
| Transferred manifest, `ContentAddressedMetadataStorage.cpp:2590–2602` | Changes the existing byte-fetch decision into an exception. |
| Checkpoint recovery | Unknown ref operation and owner-kind words no longer participate in the `CORRUPTED_DATA` restart policy. |

The shared vocabulary also covers blob envelope provenance, blob metadata, catalog states, GC outcomes, hold reasons, run markers and token dialects.

Existing contrary contracts include `gtest_cas_enum_wire_table.cpp:61`, `gtest_cas_wire_vocab.cpp:81–82,328`, `gtest_cas_part_manifest_format.cpp:136,689`, `gtest_cas_blob_envelope_format.cpp:253–263` and `gtest_cas_ref_epoch_seal_format.cpp:455–469`. Several format headers explicitly document `CORRUPTED_DATA`.

There is no evidence for the frequency claim that an unknown word is “far more often” a future build than damage.

**Change the spec:** Separate the compatibility decision from the store-error fix. Either narrow the new behavior to the relevant extensible persisted fields or provide a reader-by-reader migration table, including diagnostic behavior, tests, byte-encoded algorithms and documentation. Remove the unsupported frequency claim. Preserve decoding of valid older pools without an on-disk format change.

### 6. Blocker — DESIGN — A2 safety argument

**The proposed proof assumes every above-cursor owner becomes an edge before deletion. The current fold has an explicit exception to that premise.**

Spec lines 150–156 and `ITEM2.md` section 4.

I found the following conditional counterexample under the lost-and-restored manifest model that C6 explicitly recognizes.

1. An adopted seal contains `candidate(t)` for a blob with no surviving manifest and no confirmed intent.
2. The rebuild replays a table. A writer subsequently stores a manifest, appends its precommit, observes the existing body with `HEAD`, finds no intent and reuses token `t`. The writer promotes the part.
3. The rebuild carries `candidate(t)` because the addition is above the rebuilt cursor.
4. The writer's durable build floor advances. During the next fold the manifest is temporarily missing. `Gc/CasGc.cpp:4497–4521` permits the retired-build precommit to be skipped, with no edge and no hold. `gtest_cas_gc_fold.cpp:483–522` pins that behavior.
5. The promotion emits no edge, by `Pool/CasRefProtocol.cpp:805–810`. The fold can advance past both records and create the intent for the carried candidate.
6. The manifest becomes readable again. A later fold sees an untouched zero and the same token. `Gc/CasIntentRules.cpp:140–149` authorizes a conditional body delete. The restored committed part still needs that body.

This is a code-derived counterexample under a storage-loss or delayed-visibility condition. I did **not** establish such a sequence on a backend continuously satisfying the documented read-after-write and durability assumptions.

The distinction matters because the existing pending-intent sweep argument does not cover this candidate. Without an intent and without the newly carried row, that particular reclamation path does not exist.

**Change the spec:** Make the safety assumptions explicit. Either close the missing-precommit-after-promotion path before relying on it, or restrict the safety claim to supported durable-store behavior and obtain an explicit owner decision on the remaining data-loss scenario. Add a regression test that restores the manifest after the skipped activation and checks actual part readability after subsequent destructive rounds.

CAS-648 cannot simply remain an unrelated backlog item while the proof assumes its problem away.

### 7. Major — FACT — A2 state table and suppression

**The row-carry mechanism looks sound under its intended inputs, but the stated rules are stronger than the implementation.**

`Gc/CasIntentRules.cpp:28–38,103–159` and `Gc/CasBlobInDegree.cpp:701–713,734–844`.

| Row and merge condition | Suppressed rebuild with no hooks | Later regular fold |
|---|---|---|
| Candidate, untouched zero | Carry | Create only with a canonical token, available budget and destruction permitted. The create can remain unconfirmed. |
| Pending, untouched zero | Carry | Matching `HEAD` can authorize deletion. Absent becomes standing. Another token is re-condemned. Rejected token or exhausted budget can defer the decision. |
| Standing, untouched zero | Carry | Delete the intent if allowed and its identity is usable. |
| Any row beside a surviving edge | Drop without intent deletion | Spare, with conditional intent handling. |
| Touched zero | Requires special handling even when suppressed | `decisionHeadNeed` checks this before suppression. With no `peek_head`, `settleBlob` retains the row. |
| Fresh transition | Possible creation in a suppressed regular round | Suppression alone is not a general prohibition on creating intents. |

The rebuild's safety depends on its inputs being activation-only, the supplied rows not counting as touches, no nominations, and no create, fresh, spare or decision-head hooks. The flag alone does not establish those facts.

Additional inaccurate claims:

- `candidate` means no **confirmed** intent. An unconfirmed create may have landed (`Gc/CasBlobIntents.cpp:16–48`).
- Rows can originate from orphan-intent adoption (`CasBlobInDegree.cpp:848–881`), not exclusively from a folded removal.
- A zero marker can accompany a present unusable body. `ITEM2.md` section 2 explicitly identifies that retention case.
- A pending delete requires an untouched zero and a complete intake. The spec omits the untouched condition from its main argument.
- A standing row contributes to row counts but not condemned stored bytes (`CasGc.cpp:1870–1890`).

**Change the spec:** Replace the unconditional “next round” predictions with the state transitions and their prerequisites. State the rebuild-only input invariants and test them independently of `suppress_destructive`. Describe zero markers as insufficient evidence for reclamation.

### 8. Major — DESIGN — A2 rejected-run policy and reused reader

**`previewAdoptedShard` is a diagnostic reader whose rejection contract is being reused to authorize a durable replacement.**

Evidence: `Gc/CasBlobInDegree.cpp:203–216,230–300,324–377,1170–1185`, `Gc/CasGc.cpp:7878–7898`.

| Reader outcome | Existing `previewDeletes` | Proposed rebuild |
|---|---|---|
| Fully validated | Reports rows and investigates zero markers | Carries eligible rows |
| Missing run | Records a refused shard with unknown result | Drops rows and commits |
| Corrupt row, checksum or summary | Records a refused shard | Drops rows and commits |
| Other malformed parse code | Can propagate | Spec describes generic bad bytes as refused |
| Newer format | Propagates | Fails the round, subject to the incomplete format classification |
| Store failure | Normally propagates | Must fail the round, including ambiguous stream failures |

The diagnostic caller makes no durable decision on refusal. The proposed caller permanently removes previous candidate evidence. That difference requires justification under the project's fallback rule.

There is also a cancellation and resource problem. `previewAdoptedShard` reads an entire shard, collects zero markers as well as condemned rows, and has no periodic stop callback in its loop. The ordinary merge checks for cancellation at `CasBlobInDegree.cpp:1041–1048`. A rebuild that gains this additional long scan should remain cancellable during it.

**Change the spec:** Use a validated, cancellable row-only read or adapt the existing reader accordingly. Specify peak retained data, release each shard's temporary preview promptly, and distinguish corruption recovery from an operational read failure. A normal planned rebuild should refuse to discard an unreadable adopted shard by default. Keep explicit repair behavior separate.

### 9. Major — FACT — A1 and A2 test assertions

**Several proposed assertions are impossible or do not establish the intended behavior.**

- Spec lines 105–106 require an unchanged `gc/state` token. `Gc::acquireOrRenewLease` increments `lease.seq` and writes the state at `CasGc.cpp:8081–8086,8145–8154`. A reconstruction failure after acquiring the lease can therefore change the token without adopting anything.
- “No create and no delete” is too broad. The rebuild writes runs, seals, statistics and state, reconciles the catalog, and can fence mounts. See `CasGc.cpp:7215–7219,7305–7310,7633,7664,7727–7729`.
- `ForcedRebuildSendsNoRequestAboutTheReplacedRuns` uses a backend overriding only `head` (`gtest_cas_gc_rebuild.cpp:364–402`). New run reads use `op.stream` (`CasBlobInDegree.cpp:449–456`). The old test cannot establish absence of these requests.
- A failure after a commit request has been sent can have an ambiguous outcome. The blanket statement “nothing adopted” needs a boundary at the commit request.
- The `CAS*` filter should be checked against the actual suite names for the new tests and affected existing codec tests.

**Change the spec:** Assert unchanged adopted `(snap_generation, snap_attempt)`, referenced seal, and per-life cursor/hold data. Permit expected lease mutations. Scope prohibited I/O to blob bodies and deletion intents. Record stream opens and refills in tests. Distinguish cancellation before dispatch from ambiguous commit settlement.

### 10. Major — DESIGN — A3 STOP ordering

**The early signal fixes the reported wait chain, but the text does not fully specify how it survives an intervening `START`.**

Evidence: `ContentAddressedMetadataStorage.cpp:1142–1232`, `Gc/CasGcScheduler.cpp:139–158,192–221,232–235`.

`requestStop` sets the scheduler state to stopped. `start` joins old workers before returning the state to running and resetting the stop timestamps. The cancellation signal is the scheduler state itself.

The original running worker cannot silently continue through that restart because `start` joins it first. A copied `shared_ptr` also keeps the object alive across a concurrent shutdown. Those parts are sound.

However, if the sole early signal is consumed by a waiting `START`, a new rebuild and manual `RUN` can recreate the original wait chain before `STOP` acquires `gc_scheduler_mutex`.

The wording “then takes `lifecycle_mutex` and does what it does today” must explicitly retain the **second signal before waiting for `gc_scheduler_mutex`**. Relying on the final `stop` after taking that mutex is insufficient.

The command that returns last is also not a valid general description of concurrency ordering. The lifecycle operations are serialized by locks, with an additional early cancellation effect.

**Change the spec:** Specify both signals, their linearization points, the handling of requests admitted between them, the restart/heartbeat state, and the final join. Add a deterministic test with an intervening restart, a new queued rebuild and another manual round. Test shutdown between the pointer snapshot and the signal.

### 11. Major — DESIGN — A3 `forgetDisk`

**Applying the STOP reorder to `forgetDisk` needs its own justification.**

`ContentAddressedMetadataStorage.cpp:1093–1140` detaches the scheduler and calls the pool's decommission protocol. `Pool/CasPool.cpp:1395–1436` deliberately publishes terminal intent, trips the mount fence, and only then stops and joins the GC scheduler.

`shutdown` uses a different mechanism, `beginTeardown`. `CasPool.cpp:1415–1419` explains why `FORGET` deliberately does not arm that plane.

An early `requestStop` can discard queued work before the decommission protocol starts and can allow an intervening `START` to restart the scheduler. The spec does not define whether that is intended or how cancellation interacts with the fence-first sequence.

The proposed common final assertion on `gc_stopped_since` is also inapplicable to a forgotten disk whose scheduler has been detached.

**Change the spec:** Remove the `FORGET` reorder from A3 unless its separate cancellation requirement is established. If retained, specify early cancellation separately from decommission, preserve the fence-first protocol and assert the terminal pool state, detached scheduler and absence of post-fence GC work.

### 12. Major — DESIGN — A4 queued request lifecycle

**The event table omits a real dropped outcome and conflates queued and running work.**

The missing case has an existing regression test.

`Gc/CasGc.cpp:7180–7184,8252–8259` returns `NotLeader` when the lease is lost. `gtest_cas_gc_rebuild_request.cpp:746–783`, `RequestWhoseTickFindsTheLeaseGoneIsDropped`, explicitly proves the request is discarded.

Additional distinctions:

| Event | Required specification |
|---|---|
| Request joins another | Report coalescing while preserving the original caller's force flag and the effective OR. |
| `STOP` before exchange | Discard and log the queued request once. |
| Exchange at `CasGcScheduler.cpp:837–842` | Clear the queued state and transfer ownership of the attempt to the worker. |
| `STOP` or teardown after exchange | Report cancellation of an executing attempt, separately from dropping a queued one. |
| `NotLeader` | Report that the accepted attempt was lost and must be submitted again. |
| Returned `Failed` | Report the refusal, including its reason. |
| Exception | Preserve the underlying exception severity and context. |
| Terminal exit or teardown with a queued request | Clear it once under the same mutex used to exchange it and log the correct reason. |
| Abrupt process termination | No guaranteed log. State this exception to the goal. |

`mark_loop_exited` runs both explicitly and through `SCOPE_EXIT` (`CasGcScheduler.cpp:723–743`), so logging from both sites can duplicate a warning.

A start failure with a publicly queued request appears unreachable through the normal storage interface. Initial startup starts the scheduler before publishing it, and `gcStart` and `queueGcRebuild` serialize through `gc_scheduler_mutex`. A direct scheduler test is a different case.

Changing the result status also affects the command-output contract (`CasGcScheduler.cpp:73–80`, `gtest_cas_command_output.cpp:194`, `debugging.md:757–766`).

**Change the spec:** Add a queued/running/completed state table, explicit `NotLeader` handling, exactly-once logging ownership, and a policy for coalesced requests. Prefer retaining the established `Queued` status and exposing coalescing separately if changing status text would break clients. Document the two new columns in `docs/en/operations/system-tables/cas_gc.md`.

### 13. Major — DESIGN — B1 and B2 generation and pool selection

**The stated monitoring guarantee is broader than the listed fixes.**

B1 correctly identifies the 12 bare statistics arguments. However:

- SQL overview panel 48, `cas-sql-overview.json:2944–2945`, filters to hosts with both measurements before computing the newest generation. A lagging host with complete counters can therefore win when the newest host lacks a counter.
- SQL GC panels 26 and 27 intentionally take the largest figure reported during a minute, without matching the generation. Their descriptions acknowledge this. That may be useful for peaks, but it contradicts a blanket newest-generation guarantee.
- SQL panels 25 and 30 compute statistics age separately using `max(statistics_time)`. If the promised age is the selected generation's age, its timestamp must come from the same tuple.

B2 also uses insufficient PromQL semantics. `max by (job)` and `on (job)` alone cannot select a particular host's values. Generation comparisons need the appropriate many-to-one matching, while joining a selected generation back to a metric needs host identity as well.

The `absent` expressions at native alert lines 301, 311 and 322 cannot be made per-job merely by regrouping the maximum. A healthy job can still hide a missing job. The existing operator rules demonstrate the relevant baseline-and-`unless` pattern.

Other native pool-wide siblings include `CasNoGcLeader`, `CasGcSchedulerMissing`, `CasGcNoFirstSuccess`, `CasGcStoppedEverywhere`, `CasGcSuccessStale`, `CasGcRoundSlow`, `CasMountsFencedByGC`, `CasFsckProblem` and `CasFsckIncomplete`, at `cas-alerts-prometheus.yml:136–277`. The server-down rule at line 220 even hard-codes `job="clickhouse"`.

**Change the spec:** Define precisely which panels show newest available statistics and which show historical peaks. Correct panel 48. Define the full pool and host label sets, grouping at every aggregation and join, and the expected absent-series universe. Include or explicitly defer each native-rule sibling. State that the original PR 3133 dashboard example is already fixed for separate `(namespace, chi)` installations.

### 14. Major — DESIGN — B3 missing statistics

**The proposed new alert overlaps an existing alert, and the new tile does not satisfy the reviewed panel's contract.**

Evidence:

- `cas-alerts-operator.yml:309–311` and `cas-alerts-prometheus.yml:321–323` already define `CasPoolStatisticsMissing` with a 30-minute threshold and a leader prerequisite.
- The corresponding tests already cover presence, absence and no-leader cases at `cas-alerts-operator.test.yml:1975–2005` and `cas-alerts-prometheus.test.yml:1979–2015`.
- `monitoring.md:756,764` and the monitoring README describe this policy.
- `CasDiskMetrics.cpp:176` emits `CASDiskIsLive` with value zero as well as one. `unless` alone tests series presence.
- The spec says no new panels at line 33 and proposes a new tile at lines 255–261.

`FACTS2.md` lists **14** GC panels using generation selection, including stat panels 21 and 42, plus 11 overview panels. The spec counts 12 GC panels. The separate overview age panel 24 also loses a disk without statistics.

More importantly, the exact panel raised in PR 3166, `Unknown sums` panel 44, can still show only a green disk while another selected disk has disappeared. A neighboring warning does not change that result.

A leader with no statistics and a follower still publishing an old generation is another unresolved case. The current documentation explicitly describes it.

**Change the spec:** Use the disk-presence baseline in panel 44 itself and specify an unknown value that cannot be mistaken for `all known`. Define the treatment of non-live disks, absent snapshots, older-release members, disabled GC, missing leaders and lagging followers. Modify the existing alert if its semantics are changing. Make the threshold and leader prerequisite explicit owner choices. Avoid adding a near-duplicate rule.

### 15. Major — DESIGN — B5 deleted-byte attribution

**The problem is already established by the expression and its description. A per-disk fix cannot be derived from an unlabeled counter.**

Prometheus GC panel 38 uses `sum by (namespace, chi)` of `CASBlobsDeletedBytes` and a `group_right` join with the per-disk derivative. Its own description states that each line includes deletions from the other disks.

There is a SQL sibling. GC panel 44 sums the selected disks' garbage but adds `ProfileEvent_CASBlobsDeletedBytes` from the selected servers, without disk attribution. Selecting one disk of a multi-disk server still mixes populations.

**Change the spec:** Choose a cluster-wide estimate over the same population for both operands and both dashboard implementations. Define what happens when a subset of disks is selected and when an input disk is unknown. A per-disk result requires an actual per-disk deletion metric, which should be a separate feature decision.

### 16. Major — DESIGN — C2 retry relaxation

**The proposed change removes an intentional test guarantee without establishing the replacement guarantee.**

`tests/integration/helpers/cas_paced_body.py:145–155` observes only the claimed paced request. A retry has a different request ID. `test_paced_body.py:96–110` explicitly verifies that a successful subsequent request cannot mask the original failed PUT.

The integration control invokes `wait_upstream_ok` before `assert_fetch_completes` (`test_cas_request_window/test.py:2174–2188`).

The original reviewer proposed watching CI and relaxing the assertion if the failure actually occurred. No such evidence is cited in the spec.

**Change the spec:** Drop C2 from this PR. Keep the existing assertion and record the conditional follow-up. If CI demonstrates the problem, require evidence that a retry of the same logical operation succeeded, distinguish transient failures from permanent ones, and retain negative tests for unrelated successful requests.

### 17. Minor — PROSE — C6, C7, C8 and A2 documentation census

**The prose changes omit contradictory sibling sites.**

- `utils/cas-monitoring/README.md:168,180` still recommends draining condemned candidates.
- Both alert files repeat that the rebuild drops every condemned row, at operator lines 295 and 305 and native lines 307 and 317. The alert fixture annotations repeat the same text.
- The command result and drop behavior also appear in `debugging.md:548–549,757–766`.
- `gtest_cas_gc_pool_statistics.cpp:3884,3932` uses `manifest lands` as both a generated operation label and an expected coverage label. Changing only the former breaks the test.
- `gtest_cas_gc_fold.cpp:491` also describes a precommit whose manifest was never written.
- `CasPool.cpp:993` and `CasServerRoot.cpp:684,691` direct operators to `is_leader = 1`, independently of the scheduler refusal.
- C6 should distinguish a missing **removed** precommit, which the fold skips at `CasGc.cpp:4494–4495`, from a missing **added** precommit, for which the build floor matters.

The operational guidance on leadership should explain how to correlate the reported lease owner with scheduler `gc_id` and `leader_server_root_id` when available, how to handle a stopped scheduler, and why a manual round cannot steal another server's lease.

**Change the spec:** Add all these sites to the documentation and test-comment census. Include the updated `ReplayOwners` keys. Record the disposition of the historical PR-description comments and external merge-order question.

### 18. Minor — PROSE — Goals, backlog, and gates

**Several commitments are inconsistent or unverifiable as written.**

- The absolute reclamation goal at line 19 conflicts with the retained chain-end, held-life and refused-run exceptions.
- The no-new-panels non-goal conflicts with B3.
- The guarantee that every discarded request is logged conflicts with abrupt restart.
- `FACTS.md` counts a test as one of the predicate sites. The pinned tree has ten production call sites of `isMalformedStoredRecordError`, including `ownerChangesAbove`. There are not eleven other production sites.
- The exact target tree moves several references in the older fact file. In particular, the emulated observation exception is at `:541`, not `:531`.
- The backlog proposes closing CAS-637 while retaining potentially unresolved items as notes. A known user-visible consequence needs an explicit disposition before closure.
- The assertion that PR 3144 supersedes the earlier CAS-506 owner decision is not established by the existence of the implementation.
- I found the monitoring rule fixtures and their documented invocation, but no existing dashboard lint implementation in `utils/cas-monitoring` or the inspected test/CI references. The gate needs an executable name and location.
- The retrospective's final Q7 contains five numbered process rules. Q6 contains seven earlier lessons. I applied both sets.

**Change the spec:** Narrow each guarantee to its actual evidence, correct the site counts, identify the dashboard lint or explicitly add one, and make closure of the relevant backlog items conditional on their acceptance criteria.

## 3. Adversarial review of A2

The independent safety review requested by the spec should distinguish the following results.

| Sequence examined | Result |
|---|---|
| Candidate reused by a writer before the rebuilt cut | Safe under the durability assumptions. The rebuilt edge drops the row. |
| Candidate reused after that table's replay | Safe if the following fold observes the activation. The missing-manifest exception is Finding 6. |
| Pending token encountered by a writer | The writer reads the intent after its `HEAD` and republishes when required (`CasPartWriteTxn.cpp:508–526`). The old token cannot authorize deletion of the replacement. |
| Body replaced before the next regular round | The pending decision observes a different incarnation and re-condemns it. The original conditional delete does not apply to the replacement. |
| Two servers, competing leader between seal read and lease acquisition | The generation/attempt check at `CasGc.cpp:7186–7191` rejects a changed adopted seal. |
| Leadership changes during rebuild | Lease renewal and final conditional state replacement fence the obsolete attempt (`:7282–7289,7727–7735`). |
| Leadership changes during a later destructive fold | Parent pending rows cause a post-intake state-version confirmation (`:5166–5206`). A failed confirmation suppresses destruction. |
| No-byte copy between two table replays | The destination can be missed by the rebuild. The following complete fold must see the destination addition or another relevant touch. A touched zero cannot authorize the pending delete. |
| Life rebuilt at chain end | Safe only if the replay's owner state is authoritative and every current owner was counted. The evidence for that condition needs strengthening as described in A1. |
| Held life | A hold above the rebuilt cut survives (`:7575–7589`). A carried hold suppresses destructive work in an ordinary fold (`:5134–5164`). |
| Multiple shards | Row validation checks shard placement, sort order, duplicate sentinel rows, parent-round stamps and summary equality (`CasBlobInDegree.cpp:324–377`). A row-only shard needs a forced final flush. |
| Repeated rebuilds | No inherent format problem found. Carried row stamps precede the later rebuild round, and the newest adopted seal is the relevant parent. The new parent-row input must be supplied exactly once per shard. |
| Zero markers | No useful token evidence to carry. Their omission does not establish that no body can leak. |

I found **no additional deletion sequence on a continuously conforming store** in the interleavings above. That is a conditional result from inspecting the existing protocol. The new merge input does not exist yet, and its implementation cannot be validated from a design document alone.

The safety argument should explicitly retain these invariants:

1. GC never fetches a condemned blob body to revive it.
2. Every body delete remains conditional on its observed incarnation.
3. Ordinary insert reuse by `HEAD` remains intact.
4. A rebuild never derives condemnation from a blob listing.
5. A row is supplied only from the adopted, validated parent.
6. A destructive fold requires complete intake, no unresolved hold, appropriate parent confirmation, and an untouched zero.

## 4. Testability

The following predictions are based on source inspection. I ran no tests.

| Item | Expected to distinguish the change at `87a4515908ab` | Would pass anyway or needs strengthening |
|---|---|---|
| A1 | Invalid incarnation injected specifically during the cursor-window walk, newer-format cursor, cross-epoch head, unknown manifest algorithm, fsck invalid store observation | The existing same-epoch newer-format test already passes. Bad bytes at the cursor are a preservation test. Injecting the malfunction during initial recovery can also pass without fixing the window. |
| A1 error classification | Invalid raw token with one-attempt assertion, ambiguous-write settlement, emulated condition checks, recovery with moved checkpoint | Throwing an arbitrary `CORRUPTED_DATA` from a test backend does not exercise the proposed new code. The promised moved-base regression is absent from the named test list. |
| A2 | Candidate with proven absent intent and deleted manifest, pending and standing row persistence, row-only shard, preserved statistics, failing adopted-run stream | Eventual pending reclamation already works through the intent sweep. Dropping referenced rows, preserving live bodies, avoiding stale-token deletes, ignored listed-seal rows and a stopped rebuild already have safe old behavior. Assert actual row carriage first. |
| A2 randomized | A seeded history with candidate creation, actual absence of intent, manifest removal, rebuild and eventual reclamation | A random generator may never reach the required state. Existing `may_stay` allowances must not excuse the candidate being tested. |
| A2 determinism | Compare repeated rebuilds containing carried rows, including a final empty edge bucket after an exact-budget flush | Identical seals without rows already pass. |
| A3 | Parked rebuild with `RUN` and `START` demonstrably waiting, or a separately parked FSCK holding `lifecycle_mutex` | `STOP` alone and `RUN` plus `STOP` already pass. A second rebuild alone does not reproduce the lifecycle inversion. Assert the signal before releasing the parked operation. |
| A4 | Warning count and reason for each reachable dropped state, `NotLeader`, coalescing, effective force OR, queue visibility before exchange | Observing that the column ultimately returns to zero or that a request never ran does not prove a warning was emitted. Start-failure coverage needs a reachable harness. |
| A5 | A deterministic pause in `ReplayOwners`, committed follower insert and read while paused, release, subsequent reclamation and data verification | The overlap test can already pass by chance. The move of the owner map is a performance cleanup, with no expected functional failure before the change. |
| B1 | Extracted SQL with old complete and new incomplete generations on two disks, plus a no-statistics disk | A single generation or a fixture in which both generations have values will pass today. Include growth panel 48. |
| B2 | Two jobs with different generations, one missing a counter or leader, multiple hosts per job, and overlapping instance labels | A single job, different disk names alone or merely parsing the rules are insufficient. |
| B3 | Existing panel 44 returns an explicit unknown for the disk lacking statistics while the other disk remains green | Testing only a new missing-series expression leaves the original reviewed expression unchanged. Include leader absent, GC disabled and stale follower cases. |
| B4 | JSON check over every SQL timeseries target | Directly distinguishes all 16 current `true` settings. Leave table and stat targets outside this check. |
| B5 | Two-disk fixture with reclamation on only one disk, including subset selection | A single disk cannot expose the error. Test the SQL sibling as well. |
| C1 | Assert both client profiles actually execute their intended path and preserve all current counter and request assertions | Likely passes on the current product implementation. This is coverage, which is appropriate. |
| C2 | If retained, a correlated successful retry and negative controls for no retry, unrelated retry and permanent failure | The proposed relaxation contradicts the existing `test_successful_retry_cannot_mask_failed_put`. |
| C3 | Match the actual assertion prefix and separately demonstrate independence from serialized record content | The corrected regex already matches today's exception. This is a legitimate test-quality change. |
| C4 | Verify each operation is still in progress at the pause and resume through guaranteed cleanup | Existing controls normally pass without any change. Avoid changing the timing of the cut cases. |
| C5 | Query-specific fixtures or known-result assertions for the intended scenarios | `06037_cas_runbook_queries_analyse` already passes without the two new queries. It primarily checks analysis and a minimum statement count. |
| C6–C8 | Targeted checks of generated labels, schema, refusal messages and contradictory documentation | General build and query-analysis gates cannot establish the truth of operational prose. |

The retro's fixture rule should apply to every dashboard query that relies on per-disk generation selection, including queries considered already fixed. Extract the actual expressions from the delivered dashboards so tests cannot silently diverge from them.

## 5. Scope and pull-request structure

I would split the work.

| Series | Recommendation |
|---|---|
| A1, A3, A4, A5 and corresponding documentation | One focused GC correctness and diagnostics PR. Resolve the error and lifecycle contracts first. |
| A2 | Separate GC reclamation PR with its safety review, deliberately chosen recovery policy, failing candidate regression and compatibility tests. |
| B1–B5 | Separate monitoring PR. Include the actual dashboard fixtures and updated alert documentation. |
| C1, C3, C4 and independent C5–C8 work | Small independent changes or grouped with the behavior they document. Defer C2. |

These should target the intended integration branch directly, without stacking. If PR 3167 has not merged into `antalya-26.8`, wait for it or explicitly include the necessary changes in a single direct-target PR.

The justification at spec line 296 does not hold. B contains cross-pool alert semantics, label assumptions, dashboard coverage and potentially a monitoring-policy change. C includes multiple unrelated integration-test controls. C7's dependency on A is a reason to put those documentation updates with A.

The smallest immediate safe alternative for review item 2 remains a post-lease warning and count for outstanding candidates, with the current limitation documented. That would address the original review request while the more consequential reclamation change receives independent review. It would not satisfy the stronger leak-elimination goal, so the distinction must be explicit.

## 6. Open decisions

The three listed decisions are real, but insufficient.

| Decision | Recommendation |
|---|---|
| Shared store-answer code versus CAS-local distinction | Prefer the smallest mechanism that preserves all existing non-rebuild request semantics. A shared code is reasonable if the impact table is completed. |
| Store failure reading an adopted run | Fail before adoption. Do not discard rows on an operational failure. |
| Native Prometheus pool identity | Establish an explicit deployment contract. `job` is acceptable only if it genuinely identifies exactly one pool for the applicable disk. |
| Planned rebuild versus destructive historical repair | **Owner decision required.** Define what authorizes abandoning removal history and unreadable parent rows. |
| Safety with a lost or restored manifest after promotion | **Owner decision required.** Address Finding 6 before relying on the unconditional parent-validity claim. |
| Scope of unknown-enum reclassification | Decide whether this is a targeted compatibility correction or a deliberate shared-codec contract change. |
| `FORGET` early cancellation | Establish whether it belongs in this change and how it preserves the decommission protocol. |
| Queued result compatibility | Retain `Queued` or explicitly introduce a new result status and update consumers. |
| Missing-statistics alert policy | Decide leader prerequisite, duration, treatment of non-live disks and overlap with the existing rule. |
| Monitoring estimates without disk-labelled deletion bytes | Choose cluster-wide attribution, subset suppression or a separate instrumentation change. |
| Rebuild command's long-term operational model | Reconfirm the earlier CAS-506 decision instead of inferring its reversal. |
| Listed-only seals and sweep cursors | Keep the recommendation to exclude unadopted rows and reset the sweep cursors, but state these decisions in the spec. |
| PR boundaries and dependency on PR 3167 | Resolve against the actual integration-branch state before implementation. |

## 7. Final verdict

**REWORK.**

The two highest-priority revisions are:

1. Establish an explicit fail-closed reconstruction contract that distinguishes planned rebuilding from irreversible repair.
2. Complete A2's deletion-safety proof against the existing missing-precommit behavior, including the lost-and-restored manifest case.

After those, complete the error-classification and scheduler state tables, correct the monitoring semantics, and remove the unsupported C2 relaxation.

The proposed direction does not require a new pool format, revival `GET`s, unconditional blob deletion or removal of insert-side `HEAD` reuse. Those constraints should remain unchanged.

## 8. What I did not check

- I did not modify any files, create a report file, change branches, inspect build directories, start servers, run builds or execute tests.
- I did not run `promtool`, Grafana, the dashboard datasource, SQL fixtures or integration scenarios. Dashboard conclusions are from the stored expressions and rule definitions.
- I did not verify live GitHub merge state, external regression PR 188, historical PR descriptions or independent CI evidence for paced-request flakes.
- I did not reproduce the conditional data-loss sequence in Finding 6. I established it by tracing the relevant code paths and identified the storage condition it requires.
- I did not establish the real-world frequency of malformed store tokens, delayed manifest visibility or unknown enum words.
- I did not verify every underlying object-storage SDK's behavior on interrupted streaming reads, or prove that every possible transport exception is distinguishable from a decoder exception.
- I did not measure the memory cost of reading condemned rows or the largest adopted shard in a production pool.
- I did not formally verify the distributed GC protocol, every possible writer interleaving, or all mixed-version combinations.
- I did not review an implementation of the proposed changes, which does not yet exist. The test predictions and safety conclusions are design-level assessments against `87a4515908ab`.
tokens used
243,715
# Design review — CAS review findings follow-up

**Verdict: REWORK**

The design addresses both blocking cases from PR 3144, and carrying condemned rows from an adopted seal is a promising solution to the planned-rebuild leak. I would not approve the specification for implementation yet. The main problems are the remaining consequential fallbacks, an incomplete safety argument for carried rows, the consequences of changing shared error classifications, and several monitoring changes that do not achieve the stated goals.

I reviewed the specification, its three fact files, the supplied review comments and retrospective, and the relevant source at `87a4515908ab`. All findings below concern the **design**, including places where its supporting facts are incorrect or incomplete.

Source paths below are relative to the repository. `CA/` denotes `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`. Specification line numbers refer to `2026-12-21-cas-review-findings-followup-design.md`.
