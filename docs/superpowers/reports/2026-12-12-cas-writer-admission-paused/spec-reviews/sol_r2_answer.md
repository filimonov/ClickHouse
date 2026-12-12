**Verdict: READY WITH FIXES.** No Critical finding. The admission design covers the reported corruption and transfer paths, but two concurrency rules need to be explicit before implementation.

References below use the spec’s code aliases.

**Important — cleanup-prefix ownership is underspecified**

- **Spec:** [170–174](/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3011-ci/consult/redesign/spec_r2.md:170).
- **Code evidence:** `WriterCleanupQueue` currently has only `pending` and `draining` ([CasPool.h:1300](/home/mfilimonov/workspace/ClickHouse/cas-pr3011-rework/src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasPool.h:1300)). Concurrent removers separately wait on `removal_attempt_active` ([CasRefLedger.cpp:6143](/home/mfilimonov/workspace/ClickHouse/cas-pr3011-rework/src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasRefLedger.cpp:6143)).
- **Gap:** The injected `drain_claimed(origin, ns)` cannot identify a particular removal’s claim. Both arguments can be identical for concurrent removers.
- **Scenario:** Removal A skips an empty queue, acquires removal ownership, then pauses. A destructor enqueues a duty. Removal B claims that prefix and waits for A’s removal ownership. A reaches the injected callback. The spec does not say how it distinguishes B’s claim from its own empty claim. Waiting for B creates a cycle; draining or releasing B’s claim breaks queue ownership.
- **Smallest change:** Always retain exclusive per-namespace cleanup ownership during removal, including for an empty prefix; keep the queue entry until release. Alternatively, pass a per-call claim or closure into `dropNamespaceImpl`. State explicitly that callbacks and release operate only on that claim. Add the empty-queue/two-remover forced order.

**Important — specify the renewal-install predicate and its lock restrictions**

- **Spec:** [128](/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3011-ci/consult/redesign/spec_r2.md:128), [137](/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3011-ci/consult/redesign/spec_r2.md:137), and row 52.
- **Code evidence:** `DriverLease::finish` holds `driver_mutex` while publishing the deadline ([CasMountRuntime.cpp:431](/home/mfilimonov/workspace/ClickHouse/cas-pr3011-rework/src/Disks/DiskObjectStorage/MetadataStorages/ContentAddressed/Pool/CasMountRuntime.cpp:431)). `CasOperation::admitted` calls its liveness predicate; renewal liveness takes that same mutex at `R:605`. Remount redo deliberately uses the lease plane while the writer fence is closed (`R:698–714`). Ordinary unbounded renewal also uses that plane (`S:1958–1960`).
- **Gap:** “Validates that call” does not define the predicate. Applying the blanket continuation rule through `op.admitted` under this mutex can deadlock. Applying full writer `requireCurrent` would reject the deliberately closed-fence remount redo and can reject lease recovery merely because the previous writer deadline elapsed.
- **Smallest change:** Define validation separately for writer-plane and lease-plane calls. Under `driver_mutex`, compare the saved renewer identity and generation directly; prohibit callbacks that reacquire the mutex. Explicitly preserve lease-plane deadline installation under its existing driver/lease protocol without requiring an armed, unexpired writer fence.

**Minor — the administrative zombie evidence has an omitted timing assumption**

- **Spec:** [68–71](/home/mfilimonov/workspace/ClickHouse/master/tmp/pr3011-ci/consult/redesign/spec_r2.md:68).
- **Code evidence:** The tombstone write is conditional on the owner token, not the mount-slot token (`D:196–218`). A victim reclaim need not change that owner token.
- **Model evidence:** `CaEpochAllocCore_r14_core_z.cfg` and `CaEpochAllocCore_r14_tombambig.cfg` exclude tombstone application after GC fences the sending admin. This is explicit in [the results, line 699](/home/mfilimonov/workspace/ClickHouse/master/docs/superpowers/models/CaEpochAllocCore_RESULTS.md:699) and `OwnerLateLand` at model line 1059.
- **Scenario:** An unresolved tombstone remains delayed beyond admin fencing and victim reclaim. Withholding farewell delays reclaim; it does not itself invalidate the tombstone’s owner-token precondition.
- **Smallest change:** Add this timing assumption and inherited repair limitation beside the other model limitations. This does **not** require changing the accepted zombie policy or adding a model.

The zombie-equivalence rows otherwise correspond to real mechanisms:

| Spec row | Code evidence | Model evidence and limits |
|---|---|---|
| Ref log | `L:1420–1503`, conditional slot creation and seal following | `CaRefLogOnlyAppendCore_safe_lateland.cfg`; the stated clock/completion caveats are accurate |
| Catalog | `C:380–416`, fresh life per decision and disabled unresolved resend | `CaRefCatalogCore_safe.cfg`, `_churn.cfg`; partial lifecycle evidence |
| Snapshot / `_ckpt` | `L:5411–5422`; `K:93–171` | Ref-log `safe_lateland` includes abstract snapshot publication, not every split C++ step |
| Manifest | `B:685–691,735–747,1421–1431`; sweep premise `453–529` | Manifest-model bounded runs do not establish unbounded late-request safety; the spec acknowledges this |
| Blob / copy / delete | `B:419,445,497–532`; `G:681` | `CaBlobIntentProtocol_safe_pub_integrity.cfg`, `_safe_p1_late_body_delete.cfg`; multipart remains outside scope |
| Namespace files / mountpoint objects | `O:19–22,40–41` | No cited model establishes protection against repeated tokens; the row correctly admits that limit |
| Staging | `T:1252–1258`; `S:2301–2306` | Key isolation follows from code; late-upload debris remains possible |
| Renewal / administration | `S:2050,2084`; `D:138–218` | `CaMountRenewRetryCore_safe.cfg`; administrative qualification above is needed |
| Write-once bulk deletion | Typed keys and deletion evidence at the listed GC sites | `_safe_p1_late_intent_delete.cfg` supports the recreated-intent case within its bounds |

I found no additional production mutation sink missing from the inventory. Create, replace, both `readModifyWrite` forms, catalog `submit`, publication, removal variants, direct staging I/O, native copies, finalizers, rollback, relink callbacks and read-triggered maintenance all have corresponding origin rules. I found no request kind that becomes stronger solely because late sending occurs in the same process, provided the required reply isolation is implemented.

The armed-epoch witness is sound as specified: publication after successful conditional rearm prevents failed attempts from authorizing retirement; a stale witness read only delays retirement. The abandon rules and epoch-first floor retain potentially granted bodies. A1–A5 and the admission findings map to closing rules, with the owner-approved A4 cleanup change and the explicitly deferred same-mount life-binding work clearly distinguished.

The user-visible error table and five-page documentation list match the code. No further mechanism appears necessary for the stated guarantee.

Read-only review completed at `e33792c213b1`; no files edited, builds performed or tests run.
