**Verdict: NOT READY.** Immutable origins and the reserve/probe ordering are sound foundations. The remaining problems are a permitted fresh-authority escape, an unsupported time-bound claim, and incomplete contracts at the transport and user boundaries.

Line numbers below refer to [the spec](/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3011-ci/consult/redesign/spec_r1.md). Short code paths are relative to `src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/`.

1. **Critical — terminal cleanup can still borrow successor authority.**  
   **Spec:** 49, 137–138, 245.  
   **Evidence:** `Pool/CasPartWriteTxn.cpp:1291–1297` sends superseded, never-precommitted builds into cleanup; `Pool/CasPartWriteTxn.cpp:1422–1431` currently captures fresh authority and deletes their manifests.

   The proposed `reclaimNeverSubmitted` preserves a version of that escape: an old build reaches terminal abandon after rearm, captures the successor’s admission, then submits fresh `HEAD`/`DELETE` requests. Proving that deletion is harmless does not satisfy the chosen prohibition on old work submitting new requests. Calling it a “fresh disposal decision” needs an actual independent maintenance boundary; a synchronous continuation of old abandon does not establish one.

   **Smallest spec change:** remove this fresh-admission collector. Superseded abandon retires eligible bookkeeping and leaves bodies to the existing orphan sweep. That sweep already compares epoch before sequence (`Gc/CasOrphanManifestSweep.cpp:538–561`). Test submissions against the work’s original admission, so relabelling a request with a fresh token cannot hide the violation.

2. **Important — the asserted maximum reservation lifetime does not follow from existing timeouts.**  
   **Spec:** 81–82, 330.  
   **Evidence:** `src/IO/S3/PocoHTTPClient.cpp:211–216` installs send/receive timeouts; `:702–728` streams the body and subsequently receives the reply. Request throttling precedes transmission at `:502–523`. Further retries exist in `src/IO/S3/Client.cpp:751–798,896–954`.

   These are not an end-to-end deadline from reservation to client exit. A progressing upload can outlast `request_timeout_ms`; an SDK call can also include additional attempts and waits. A reservation acquired above those layers therefore need not disappear within the claimed envelope. Repeated remount attempts remain `Busy`.

   **Smallest spec change:** specify the actual termination contract for a reserved physical attempt, including streaming and response consumption. Put preparation, throttling and retry waits outside the reservation wherever possible. Do not claim a bounded reservation lifetime from socket timeouts alone. Any deadline-triggered release must first ensure that the client cannot send again, as line 81 correctly requires.

3. **Important — “actual sender” is still an implementation placeholder.**  
   **Spec:** 83–88, inventory rows 3–5 and 25, tests 321–322.  
   **Evidence:**
   - Cancellation/destruction can send `AbortMultipartUpload`: `src/IO/WriteBufferFromS3.cpp:246–249,274–279,486–517`.
   - Native copies have separate create, complete, abort and part-copy senders: `src/IO/S3/copyS3File.cpp:171,223,271,766,882`.
   - Conditional deletion can retry after credential refresh outside the client retry strategy: `src/Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.cpp:306–320,636–660`.
   - Local emulated publication ends in a filesystem rename: `Backend/CasObjectStorageBackend.cpp:536–563`.

   The broad requirement to cover multipart operations and internal retries is correct, but the spec does not define the callback’s carrier, propagation or precise lifetime through these layers. Implementing only the named `WriteBufferFromS3` finalization changes leaves native-copy and cancellation senders uncovered. Holding an outer guard across the entire backend call avoids that hole but contradicts the intended per-request lifetime and exclusion of preparation/waits.

   **Smallest spec change:** add a concrete transport callback contract and a sender checklist covering ordinary writes, copies, multipart aborts, credential reissues and local publication. State explicitly what stale `noexcept` cancellation does when its abort request is refused. These are missing explicit transport continuations, rather than a missing top-level CAS mutation verb.

4. **Important — cleanup requires an armed-epoch witness that the implementation design never defines.**  
   **Spec:** 133, 138.  
   **Evidence:** `Pool/CasPool.cpp:1732–1735` publishes the new live epoch before conditional rearm at `:1783–1792`. `Pool/CasMountRuntime.cpp:294–298` also publishes lease fields before the rearm CAS can fail.

   The spec correctly says that a published pair or trip is insufficient to retire old duties. But it adds no representation or accessor for “a strictly later armed epoch.” Implementers must invent that synchronization. Using either existing epoch publication would retire duties during an attempt that never successfully arms.

   **Smallest spec change:** define a nonthrowing, monotone record of the last successfully armed epoch, updated only after successful rearm, and specify its publication/read ordering. Add the forced order: publish successor epoch, defeat rearm with another trip, attempt duty retirement—floor and duty must remain.

5. **Important — the SQL retry contract and documentation scope remain incomplete.**  
   **Spec:** 11, 125–127, 337.  
   **Evidence:** refusal helpers throw `NETWORK_ERROR` in `Backend/CasRequests.cpp:99–102,128–139`; its numeric code is 210 (`src/Common/ErrorCodes.cpp:179`). However:
   - Ordinary database exceptions leave replicated insert commit processing in an error state (`src/Storages/MergeTree/ReplicatedMergeTreeSink.cpp:1228–1235`).
   - Replicated background work records failures in queue/mutation status (`src/Storages/MergeTree/ReplicatedMergeMutateTaskBase.cpp:105–145`).
   - A plain mutation records the failure before propagating it (`src/Storages/MergeTree/MutatePlainMergeTreeTask.cpp:150–167`).
   - `Atomic` table drop has a deferred physical-deletion stage (`src/Databases/DatabaseAtomic.cpp:192–207`).

   “Retry in a new transaction” does not identify who retries, whether an acknowledged operation remains queued, or what a synchronous waiter sees. Also, `RefAdmissionRefusedException` proves only that the item’s own ops were unsent; earlier catalog/checkpoint effects may exist (`Pool/CasRefLedger.h:43–45`).

   **Smallest spec change:** add an operation table covering:
   - `INSERT`: caller-visible failure and client retry/deduplication responsibility.
   - Merge, mutation and fetch: failed attempt discarded; which scheduler/queue creates fresh work.
   - Synchronous mutation/`ALTER`: waiter behavior and any wrapping error.
   - Foreground `ALTER` and asynchronous versus synchronous `DROP`: partial effects and retry owner.

   Require updates to `architecture/mounts-and-leases.md`, `architecture/part-lifecycle.md`, `architecture/replication.md`, `operations/troubleshooting.md`, and the timeout description in `configuration.md`, alongside `namespaces.md`. The mount documentation currently describes immediate pre-call checks and says reads are ungated (`architecture/mounts-and-leases.md:150–152`).

6. **Minor — explicitly replace the outer namespace-drop pre-drain.**  
   **Spec:** 134–136, 341.  
   **Evidence:** both `Pool::dropNamespace` overloads currently call `mutateRefsAfterWriterCleanup` before entering the ledger (`Pool/CasPool.cpp:2260–2272`); that wrapper drains first (`Pool/CasPool.h:1316–1319`).

   Leaving those wrappers in place prevents the new ledger terminal-cleanup path from being reached when ordinary draining refuses a `Removing` namespace—the backlog problem this design claims to absorb.

   **Smallest spec change:** explicitly require both wrappers to bypass ordinary pre-drain and delegate prefix ownership to the new removal path.

On the coordinator’s questions:

| Question | Judgment |
|---|---|
| **a. Reserve pure reads?** | Pure reads need no reservation to prevent durable writes. Read-triggered recovery and maintenance must retain the origin, and their writes must reserve. However, line 5 literally prohibits *any* new storage request; under that literal interpretation reads need coverage too. The spec must make the scope explicit before removing their reservations. |
| **b. Guard only authoritative effects?** | **No, under the chosen guarantee.** An old blob, manifest or staging submission remains a prohibited new request even when its late effect grants nothing. The lost-reply allowance concerns requests already handed off; it does not authorize later submissions. Such narrowing would lose the submission guarantee. |
| **c. `WriteBufferFromS3.cpp`** | A sender hook is required for the chosen guarantee with current streaming/staging paths, including multipart cancellation. Its transport plumbing also reaches copy and retry layers beyond this file. |
| **c. `DiskObjectStorageTransaction.cpp`** | No additional change demonstrated necessary. It already passes the owner into `tryCreateWriteBuffer` and routes CAS operations eagerly (`:114–119,297–305`). Bind inside CAS. |
| **c. `DataPartsExchange.cpp`** | No additional change demonstrated necessary. Enforce stale prepared-handle refusal in the CAS implementation while preserving the existing opaque prepare/promote contract. |
| **c. `WriteBufferInlineOrBlob.cpp`** | No additional change demonstrated necessary. Its existing creation/finalization callbacks can capture the original CAS access (`:25–34,60–77`). |

The **reserve/probe ordering argument is valid** with the specified acquire-release RMWs. A surviving earlier reservation makes the probe busy; a later reservation acquires the trip through the counter’s RMW chain and fails its final fence check. The existing retry schedule is indeed 1, 2, 4, 8, 16, then capped at 30 seconds (`Pool/CasMountRuntime.cpp:934,976–991`). I found no new lock cycle inherent in the counter. Preserve unlocked I/O, drainer claims, and renewal-driver lock release; existing recovery/publisher joins remain separate waits.

The forced-order tests are a strong base and correctly require submission journals, hooks and no sleeps. Add the specific orders above, actual multipart-abort/copy/credential-retry boundaries, and a progressing stream that exceeds one socket-timeout interval. For an active reservation, assert `Busy` first, release the sender, then force the retry; never wait for rearm while holding the event that prevents it.

A **small admission TLA+ model is worth keeping**: it tests the composition missing from the lifecycle model. Keep its focus on immutable work identity, reserve/check/send, probe/rearm and deferred continuation. It does not prove C++ memory ordering or that real transport calls terminate; those need the written ordering argument and transport contract.

Read-only review completed at `e33792c213b1`. No files edited, builds performed or tests run.
