**Verdict: READY.** Reviewed against `e33792c213b1`. No remaining Critical, Important, or Minor findings.

The [round 3 spec](/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3011-ci/consult/redesign/spec_r3.md) closes the relevant round 2 findings without introducing another authority-transfer path.

Using the spec’s code aliases:

| Review area | Assessment and evidence |
|---|---|
| Write-path inventory | No missing production mutation path found. The rules cover both conditional-update forms, catalog `submit`, publication, removal variants, direct staging I/O, native copies, finalizers, rollback, relink callbacks, and read-triggered maintenance. The problematic current-admission sites in `T:573,1252`, `B:1422`, `L:331,6078`, `O:18,40`, and `P:2133–2175` have corresponding migration rules. |
| Runtime and reply isolation | Spec lines 143–147 require origin and target checks on resident, refreshed, cold, and continuation paths. The append-install precedent is real at `L:4858–4889`: admission is checked under `state_mutex`, followed by lane, attempt, bytes, and base validation. Generation-scoped mutable views and fills close the corresponding cache handoffs. |
| Duty retirement | The replacement for `last_armed_writer_epoch` is sufficient. Spec line 176 requires a current drainer, a common domain, and a strictly higher writer epoch. Startup arms before publication (`P:1062–1077`); remount publishes a strictly higher epoch and conditionally rearms (`P:1714,1732,1783`). A defeated rearm cannot mint the validating successor origin. |
| Namespace removal | Steps 1–4 now preserve per-call claim ownership, including the empty-queue case. A caller without a claim cannot settle or release another caller’s prefix. Removing the pre-drain is sound: the terminal transaction removes every precommit before `RemoveNamespace` (`L:6362–6384`). Concurrent enqueues remain outside the claimed prefix. |
| Renewal installation | Spec lines 132–137 resolve the recursive-lock and closed-fence problems. `DriverLease::finish` holds `driver_mutex` (`R:431`), while renewal liveness also takes it (`R:605`). Direct identity/generation checks avoid recursion. The lease-plane exception preserves remount redo and renewal after deadline expiry (`R:709–714`, `S:1953–1960`). |
| Abandon and floors | Spec lines 170–180 distinguish supersession from deadline expiry, preserve potentially granted bodies, and explicitly accept lazy duty retirement. The epoch-first floor rule is present at `Gc/CasOrphanManifestSweep.cpp:550–561`; the later-epoch fold requirement is present at lines 498–528. |

The zombie-equivalence protections are real, with the qualifications stated in the spec:

| Request kind | Code and model evidence |
|---|---|
| Ref-log records and seals | Conditional slot creation, straggler adoption, and seal following at `L:1420–1503`; `CaRefLogOnlyAppendCore_safe_lateland.cfg`. The clock assumption and incomplete combined search are correctly disclosed. |
| Catalog replacement | Fresh life per decision and disabled unresolved resend at `C:380–416`; `CaRefCatalogCore_safe.cfg` and `_churn.cfg`. |
| Snapshot and `_ckpt` | Identical snapshot conflict handling at `L:5411–5422`; token-based stamping and monotonic checkpoint publication at `K:93–171`. Ref-log model evidence remains abstract. |
| Manifest creation/deletion | Build-specific IDs, byte comparison, and private deletion at `B:685–691,735–747,1421–1431`; the manifest-model `AdmissionBound` limitation is correctly stated. |
| Blob publication/copy/deletion | Mandatory `HEAD`, intent check, publication guard, and exact deletion at `B:419,445,497–532`, `G:681`; `CaBlobIntentProtocol_safe_pub_integrity.cfg` and `_safe_p1_late_body_delete.cfg`. Multipart is explicitly outside model coverage. |
| Plain namespace/mountpoint objects | Conditional operations at `O:19–22,40–41`. Expected absence and repeated-token limitations are accurately acknowledged. |
| Staging | Epoch/random key construction at `T:1252–1258`, older-epoch cleanup at `S:2301–2306`. Late-upload debris remains possible. |
| Renewal/administration | `CaMountRenewRetryCore_safe.cfg`; exact owner-token tombstone at `D:196–218`. Spec line 77 correctly adds the timing limitation from `CaEpochAllocCore_r14_core_z.cfg` and `_r14_tombambig.cfg`. |
| Write-once bulk deletion | Typed immutable-key deletion paths and `CaBlobIntentProtocol_safe_p1_late_intent_delete.cfg` support the stated distinction for recreated intents. |

I found no request kind that becomes stronger solely through same-process late sending once the specified origin, proof, and reply-isolation rules are applied. Shared `CasHotKeys` entries remain hints: verdicts derived from hints are reread, and writes use store preconditions (`Backend/CasHotKeys.cpp:251–326`).

No new lock-order cycle was identified. The design retains existing waits for cleanup ownership, recovery, and publishers; it does not establish a hard wall-clock bound for stalled threads or I/O.

The user-visible table and five-page documentation list match the code. A1–A5, the rearm goal, and the admission findings map to closing rules. The owner-approved A4 cleanup change and deferred same-mount life binding, fsck work, and backlog items are explicitly distinguished.

No files edited, builds performed, or tests run.
