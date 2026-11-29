# CAS backlog review by user impact (2026-11-30)

All 578 open tasks were read by `gpt-6.1-terra` (43 slices) and rated on one question: what bad thing happens to a user of CAS if the task is never done. The same pass checked each text against the code of pull request 2974 and rewrote it for reading. The rating is on each task as the label `user-impact:<critical|high|medium|low|none>`; the `priority` field is unchanged. Per-task data: `tmp/backlog-review/ALL.json` and `tmp/backlog-review/out/` in the master worktree.

Scale: `critical` = CAS cannot be used and it concerns everyone; `high` = visible problem on a hot path or in a popular scenario; `medium` = real but limited (warm path, uncommon reach, or an easy workaround); `low` = small inconvenience, or a narrow group of users; `none` = a user never notices. Severity 1 to 5: 5 = data lost or wrong, server terminates, or CAS unusable.

## Totals {#totals}

| Rating | Tasks |
|---|---|
| critical | 0 |
| high | 29 |
| medium | 189 |
| low | 118 |
| none | 242 |


| Text verdict | Tasks |
|---|---|
| valid-updated | 309 |
| valid | 205 |
| unclear | 40 |
| outdated | 12 |
| done | 7 |
| duplicate | 5 |


Priority now (rows) against the rating (columns):

| now | high | medium | low | none |
|---|---|---|---|---|
| critical | 1 | 3 | 1 | 0 |
| high | 16 | 49 | 9 | 35 |
| medium | 6 | 81 | 38 | 71 |
| low | 4 | 52 | 69 | 130 |
| - | 2 | 4 | 1 | 6 |


## Rated high (29) {#high}

| Task | Title | Sev | Reach | Path | Workaround | Evidence | Priority now | If never done |
|---|---|---|---|---|---|---|---|---|
| CAS-1 | Make per-disk garbage collection health clear to operators | 3 | common | hot | painful | observed | critical | operators can miss stalled garbage collection or misread its backlog, allowing object storage costs to grow. |
| CAS-1.2 | Show whether local garbage collection is running, stopped, or disabled | 3 | common | hot | painful | reasoning | medium | operators can mistake disabled or stopped collection for a healthy follower and overlook growing storage costs. |
| CAS-1.3 | Show a durable garbage collection backlog after restart | 3 | common | hot | painful | observed | high | operators can misjudge cleanup debt after restarts or leadership changes and overlook growing storage costs. |
| CAS-4 | Document usable garbage collection alerts and fill signal gaps | 3 | common | hot | painful | reasoning | high | operators may miss stalled cleanup or storage errors because the available signals do not form a clear alert recipe. |
| CAS-21 | Enforce the reference table cache budget as tables grow | 3 | common | hot | painful | reasoning | low | Active tables can consume more memory than the configured cache budget suggests. |
| CAS-22 | Count decoded part-folder views against the cache budget | 3 | common | hot | painful | reasoning | medium | the cache can retain more memory than its configured budget and report misleading usage. |
| CAS-29 | Keep garbage collection ahead of incoming data | 3 | common | hot | painful | observed | high | busy pools can accumulate unreclaimed objects and storage costs indefinitely. |
| CAS-29.1 | Reduce GC scans of old reference logs (spec B1) | 4 | common | hot | painful | observed | high | garbage collection can take increasingly long and leave deleted data accumulating in object storage. |
| CAS-29.5 | Keep GC HEAD read-ahead from stalling on unused hints | 4 | common | hot | none | observed | low | garbage collection may take many minutes and deleted data stays in storage longer. |
| CAS-29.10 | Limit GC work per round and resume backlog promptly | 4 | common | hot | painful | observed | high | large backlogs can make GC rounds run for many minutes and delay reclamation and server fencing. |
| CAS-71.4 | Send GC catalog removals through the shared write lane | 4 | common | hot | painful | observed | medium | frequent table creation and removal can repeatedly stop GC, leaving obsolete data and increasing storage costs. |
| CAS-75 | Limit compact-part S3 reads to the needed granule range | 4 | uncommon | hot | easy | observed | medium | concurrent compact-part queries can exhaust connections and interrupt CAS access. |
| CAS-88 | Reduce peak memory while writing a GC shard run | 3 | common | hot | painful | observed | high | garbage collection uses extra memory proportional to the pool, which can slow or constrain large deployments. |
| CAS-103 | Avoid duplicate merge work across replicas | 3 | common | hot | easy | observed | medium | replicas can waste scratch space, compute and upload bandwidth on duplicate merges. |
| CAS-175 | Quiet expected S3 cancellation messages | 3 | common | hot | easy | observed | high | routine inserts can fill server logs with harmless S3 cancellation messages. |
| CAS-248 | Count CAS retry-later failures | 3 | common | hot | painful | reasoning | medium | operators cannot reliably trend or alert on CAS retry-later failures. |
| CAS-252 | Land the concurrent mutation ordering fix on target branches | 5 | common | hot | painful | observed | high | on an affected release concurrent mutations may silently leave rows unchanged. |
| CAS-284 | Batch conditional GC blob deletes to reduce storage requests | 3 | common | hot | none | observed | high | large cleanup workloads incur extra object-store requests and costs. |
| CAS-284.1 | Batch exact-token deletes on S3 | 3 | common | hot | n/a | reasoning | high | garbage collection makes more storage requests and can cost more or reclaim space more slowly. |
| CAS-284.5 | Batch conditional blob deletes during garbage collection | 3 | common | hot | none | observed | high | garbage collection sends more storage requests and costs more on workloads with substantial churn. |
| CAS-286 | Measure part removal batches and choose a CAS parallel threshold | 3 | common | hot | easy | observed | high | Part cleanup can lag and cost extra object-store requests. |
| CAS-290 | Reduce the volume of CAS audit logs | 3 | common | hot | painful | observed | high | CAS audit logging can add noticeable object storage and merge costs. |
| CAS-321 | Match plain S3 performance on the same workload | 3 | all | hot | n/a | observed | high | Inserts, reads and other operations can take longer and cost more object-store requests. |
| CAS-321.10 | Measure remaining clone publication costs | 3 | common | hot | n/a | reasoning | low | Mutations may take longer and generate extra object-store requests. |
| CAS-343 | Bound CAS control-plane attempts by a wall-clock deadline | 5 | rare | hot | none | reasoning | high | under unusual network failures a control request can hang or arrive after lease loss, with possible data loss that has not been reproduced. |
| CAS-347 | Reconsider combining part publication and rename | 3 | common | hot | n/a | observed | low | part creation continues to use extra object-store requests and can be slower. |
| CAS-393 | Make CAS insert retries safe after an uncertain commit | 5 | uncommon | hot | painful | observed | high | a retried insert can duplicate rows or report success without inserting them after a commit error. |
| CAS-533 | Share ref-log reads between GC and the orphan sweep | 3 | common | hot | painful | observed | - | garbage collection makes repeated object-store reads, increasing cleanup time and request costs. |
| CAS-535 | Keep GC object checks moving in parallel | 3 | common | hot | painful | observed | - | GC can take much longer to reclaim unused objects, increasing storage costs. |


## Severity 5 rated below high because the reach is rare (30) {#severe-rare}

The scale lowers a rare problem. These are data-loss, wrong-data or process-exit cases: the owner decides whether rarity is enough to lower them.

| Task | Title | Sev | Reach | Path | Workaround | Evidence | Priority now | If never done |
|---|---|---|---|---|---|---|---|---|
| CAS-19 | Shut down the local upload pool after the context | 5 | rare | warm | painful | reasoning | medium | Exiting `clickhouse-local` during a CAS merge can terminate the process or access freed memory. |
| CAS-36 | Finish protecting rowless manifests and decide fenced-lease cleanup | 5 | rare | hot | none | reasoning | high | A manifest or its blobs could be deleted during a rare writer and cleanup race if the remaining safety assumptions fail. |
| CAS-44 | Prevent rebuild from losing GC holds when listings omit seals | 5 | rare | cold | painful | reasoning | medium | A rebuild after lost GC state and an incomplete listing could lead GC to delete data still in use. |
| CAS-149.1 | Keep other disks available when a CAS pool cannot open | 5 | uncommon | warm | painful | observed | medium | One unavailable CAS pool can prevent the whole server and unrelated tables from starting. |
| CAS-179 | Withhold a clean farewell while snapshot writes are unsettled | 5 | rare | warm | none | reasoning | medium | A late snapshot write after a mount is reclaimed could put stored reference state at risk. |
| CAS-180 | Protect rollback from allocation failures | 5 | rare | hot | none | reasoning | medium | a server may terminate when memory is exhausted during a failed publish. |
| CAS-193 | Keep cleanup allocations inside exception handlers | 5 | rare | hot | none | reasoning | low | an allocation failure during GC instrumentation can terminate the server. |
| CAS-253 | Investigate duplicate rows after a replica dies during partition move | 5 | rare | warm | painful | observed | high | a replica killed during a partition move may restart with duplicate rows that later merges retain. |
| CAS-255 | Fail closed when stored transaction metadata disappears | 5 | rare | warm | painful | reasoning | medium | lost transaction metadata can be mistaken for non-transactional metadata. |
| CAS-260 | Protect an existing named freeze on a CAS disk | 5 | uncommon | warm | easy | reasoning | medium | A reused snapshot name can silently produce an invalid backup. |
| CAS-276 | Support shared POSIX filesystems for CAS | 5 | uncommon | hot | painful | reasoning | medium | operators cannot safely share a filesystem CAS pool across servers, and unsupported concurrent writers can lose data. |
| CAS-276.2 | Document that a local CAS pool supports one server process | 5 | rare | warm | easy | reasoning | low | an operator may share a local pool between servers and corrupt its data. |
| CAS-277 | Install local metadata and references atomically | 5 | uncommon | warm | painful | reasoning | low | a local CAS pool can expose incomplete metadata or references during concurrent operations. |
| CAS-320 | Backport the partition move data-loss fix to 26.6 | 5 | uncommon | warm | painful | reasoning | high | a rare partition move race can silently lose rows on an affected 26.6 release. |
| CAS-326 | Investigate GC round regression after loss of state | 5 | rare | cold | painful | reasoning | low | an unproven legacy recovery race could allow a delayed cleanup request to delete data still in use. |
| CAS-334 | Prevent late publisher writes from clearing legacy GC markers | 5 | rare | hot | none | reasoning | high | a rare delayed request on a legacy marker release could leave a part referring to a deleted blob. |
| CAS-376 | Check whether rebuild can race an old catalog erase | 5 | rare | cold | none | reasoning | medium | a late catalog erase might remove a live namespace after a rebuild, if the suspected race is real. |
| CAS-381 | Prevent writes after a terminal mount decision | 5 | rare | warm | painful | reasoning | high | writes can be accepted briefly after an operator starts forgetting a mount, violating its safety guarantee. |
| CAS-383 | Verify that GC cannot delete a newly referenced blob | 5 | rare | hot | none | reasoning | medium | a newly referenced blob might be deleted, causing missing data, if the suspected race is real. |
| CAS-385 | Decide how to handle late requests across mount lifetimes | 5 | rare | cold | painful | reasoning | medium | rare delayed requests can interfere with a replacement member or acknowledge an append after its slot is reclaimed. |
| CAS-391 | Refuse a precommit grant from an older writer epoch | 5 | rare | hot | none | reasoning | high | a rare remount race may let garbage collection delete data belonging to a live part. |
| CAS-417 | Resolve an ambiguous part rename before rollback | 5 | rare | hot | none | reasoning | medium | after a rare storage fault, rows from a failed insert may appear after restart. |
| CAS-484 | Correct the unsafe remount data-safety warning | 5 | rare | warm | easy | reasoning | medium | An operator may enable unsafe remount expecting data safety, then overlapping servers can damage metadata or data. |
| CAS-486 | Bound CAS transport attempts through their final request | 5 | rare | hot | painful | reasoning | high | A delayed control-plane write could arrive after lease handover and damage the pool. |
| CAS-514 | Reject unsafe Ceph RGW stores or document the risk | 5 | uncommon | hot | painful | observed | high | a Ceph RGW race may delete data that CAS still needs. |
| CAS-519 | Rehearse restoring tables after loss of a CAS pool | 5 | rare | cold | painful | reasoning | medium | after pool loss, operators may be unable to restore tables within the time the business needs. |
| CAS-529 | Check writes through committed projection transactions | 5 | rare | warm | none | reasoning | medium | a reachable late projection write could be silently lost. |
| CAS-542 | Keep a removal lane closed when GC uses an old catalog cut | 5 | rare | hot | none | reasoning | high | a rare race can discard writes that ClickHouse already acknowledged. |
| CAS-545 | Do not publish an append that failed before its first send | 5 | rare | hot | none | reasoning | medium | a failed operation can take effect later, producing unexpected data. |
| CAS-566 | Keep query cancellation from marking healthy parts broken | 5 | rare | warm | painful | reasoning | medium | a cancelled operation can treat healthy parts as damaged and trigger repair. |


## Priority high or critical now, rated low or none (41) {#lowered}

| Task | Title | Sev | Reach | Path | Workaround | Evidence | Priority now | If never done |
|---|---|---|---|---|---|---|---|---|
| CAS-2 | Audit CAS counters against operator and diagnostic needs | 2 | common | cold | easy | observed | high | operators may waste time interpreting misleading counters or maintaining dashboards for signals that cannot occur. |
| CAS-2.1 | Resolve unreachable CAS server request counters | 2 | common | cold | easy | reasoning | high | operators may believe server request traffic is absent when the counters simply cannot record it. |
| CAS-3 | Make terminal CAS mount failures visible to operators | 3 | rare | warm | painful | reasoning | critical | operators may miss a terminal CAS mount failure or take longer to find the right recovery action. |
| CAS-29.8 | Verify per-namespace reference cleanup under catalog churn | 1 | all | none | n/a | reasoning | high | users see no direct effect because the cleanup licence is already implemented. |
| CAS-29.11 | Verify GC outcome counters beyond the old 5,000-entry cap | 1 | all | none | n/a | reasoning | high | users see no direct effect from the missing counter test. |
| CAS-29.13 | Measure S3 listing cost after the page-size fix | 1 | all | none | n/a | observed | high | the remaining stand measurement will not be recorded. |
| CAS-29.14 | Complete the GC round summary in the text log | 2 | common | cold | easy | observed | high | Operators must query system logs to understand some GC attempts. |
| CAS-31 | Keep one damaged namespace from stopping all pool cleanup | 3 | rare | hot | painful | observed | high | A damaged namespace can stop cleanup across the pool, increasing storage costs until an operator repairs it. |
| CAS-36 | Finish protecting rowless manifests and decide fenced-lease cleanup | 5 | rare | hot | none | reasoning | high | A manifest or its blobs could be deleted during a rare writer and cleanup race if the remaining safety assumptions fail. |
| CAS-72 | Measure catalog growth under namespace churn | 1 | all | none | n/a | observed | high | Users see no direct change from a measurement without a committed improvement. |
| CAS-83 | Verify recovery and cost of single-drop part removal | 1 | common | none | n/a | reasoning | high | Without the remaining verification, users do not directly experience a change. |
| CAS-89 | Design incremental GC snapshot runs | 1 | none | none | n/a | observed | high | users do not directly notice the missing design; the underlying GC performance issue may remain. |
| CAS-95 | Verify the CAS directory-probe request reductions (#2439) | 1 | common | none | n/a | observed | high | users see no direct change, but operators lack verification that startup request bursts stay controlled. |
| CAS-146 | Account for manifest writes on the current deployment | 1 | rare | none | n/a | observed | high | users may never notice because this task only attributes historical and current request counts. |
| CAS-150 | Log each mount fence and self-remount timeline | 3 | uncommon | cold | painful | observed | high | operators have trouble finding why a mount lost its lease and how long recovery took. |
| CAS-170 | Run the remaining relink-confirm liveness soak | 1 | rare | none | n/a | observed | high | the missing validation alone does not change user behavior. |
| CAS-170.1 | Run the short GCS relink liveness soak | 1 | uncommon | none | n/a | observed | high | users see no direct change; this test or research remains incomplete. |
| CAS-170.2 | Run the two-hour GCS relink liveness soak | 1 | uncommon | none | n/a | reasoning | high | users see no direct change; this test or research remains incomplete. |
| CAS-176.1 | Test catalog reads when a ref writer is superseded | 1 | rare | none | n/a | reasoning | high | Users see no direct change from adding a regression test for shipped behavior. |
| CAS-221 | Complete a four-hour chaos soak and measure server memory | 1 | all | none | n/a | observed | high | users see no direct change; the proposed four-hour stability gate remains unproven. |
| CAS-223 | Make sanitizer CAS CI shards finish within their budget | 1 | all | none | n/a | observed | high | users see no direct effect from sanitizer CI jobs timing out. |
| CAS-224 | Audit CAS test callback lifetimes | 1 | all | none | n/a | observed | high | CAS users see no direct effect, but unsafe test callbacks can disrupt CI. |
| CAS-283 | Apply CAS S3 keep-alive settings to test configurations | 1 | all | none | n/a | observed | high | users do not directly notice missing settings in test configurations. |
| CAS-284.4 | Probe conditional batch deletes before enabling them | 1 | all | none | n/a | reasoning | high | current users see no change while conditional batch deletion remains unimplemented. |
| CAS-287 | Measure whether a short ref-ledger batching window helps inserts | 1 | common | none | n/a | observed | high | The user sees no direct change from this measurement alone; an accepted follow-up would be needed to reduce insert latency. |
| CAS-302 | Decide whether to sync old CAS fixes to cas-gc-rebuild | 1 | rare | none | n/a | reasoning | high | users of current release lines see no established effect from an old branch sync. |
| CAS-315 | Avoid false corruption alarms during GC view replay | 3 | rare | hot | easy | observed | high | a transient view change can leave an operator investigating a misleading corruption alarm. |
| CAS-321.2 | Collect CAS diagnostics from timed-out CI shards | 1 | all | none | n/a | observed | high | users see no direct effect from missing CI diagnostics. |
| CAS-321.8 | Measure how long garbage collection takes to drain a backlog | 1 | all | none | n/a | reasoning | high | users see no direct change; developers have less reliable evidence for choosing GC improvements. |
| CAS-353 | Clarify lease write refusals after slow renewals | 3 | rare | hot | painful | observed | high | during a storage stall an operator may see failed writes and a misleading lease error. |
| CAS-375 | Audit model actions for steps that can interleave | 1 | all | none | n/a | observed | high | CAS users see no direct change; the requested test or model evidence remains incomplete. |
| CAS-379 | Check build liveness when capturing the ref runtime | 3 | rare | hot | painful | reasoning | high | a cancelled build may leave orphaned storage, and its effect on committed data remains unproven. |
| CAS-405.3 | Measure outage and restart behavior with the chosen lease default | 1 | all | none | n/a | observed | high | users see no direct change, but the chosen defaults remain incompletely measured. |
| CAS-405.6 | Validate the CAS request window during store outages | 1 | uncommon | none | n/a | observed | high | users see no direct change, but outage behavior with the shipped window remains unverified. |
| CAS-431 | Find why the `LightweightDelete (3)` regression job times out | 1 | rare | none | n/a | observed | high | users have no demonstrated impact; the unexplained CI timeout could conceal a product defect. |
| CAS-432 | Make ASan CAS stateless shards finish within the CI timeout | 1 | all | none | n/a | observed | high | CAS users do not directly notice the incomplete sanitizer CI runs. |
| CAS-436 | Finish the remaining CAS port and verify release CI | 1 | uncommon | warm | n/a | reasoning | high | users may lack a future release fix, but the remaining user impact is not established. |
| CAS-450 | Track and resolve CAS pull-request CI failures | 1 | all | none | n/a | observed | high | CAS users do not directly notice the CI tracking work. |
| CAS-475 | Test mixed-version pools with different lease lengths | 1 | uncommon | none | n/a | reasoning | high | users do not directly notice the missing mixed-version stand test. |
| CAS-487 | Measure the remaining cost of a ref-log append | 1 | all | none | n/a | observed | high | the requested measurement and decision alone do not change user experience. |
| CAS-505 | Cover cross-namespace copies during GC intake | 1 | all | none | n/a | observed | high | CAS users see no direct change; the requested test or model evidence remains incomplete. |


## Priority low or unset now, rated high (6) {#raised}

| Task | Title | Sev | Reach | Path | Workaround | Evidence | Priority now | If never done |
|---|---|---|---|---|---|---|---|---|
| CAS-21 | Enforce the reference table cache budget as tables grow | 3 | common | hot | painful | reasoning | low | Active tables can consume more memory than the configured cache budget suggests. |
| CAS-29.5 | Keep GC HEAD read-ahead from stalling on unused hints | 4 | common | hot | none | observed | low | garbage collection may take many minutes and deleted data stays in storage longer. |
| CAS-321.10 | Measure remaining clone publication costs | 3 | common | hot | n/a | reasoning | low | Mutations may take longer and generate extra object-store requests. |
| CAS-347 | Reconsider combining part publication and rename | 3 | common | hot | n/a | observed | low | part creation continues to use extra object-store requests and can be slower. |
| CAS-533 | Share ref-log reads between GC and the orphan sweep | 3 | common | hot | painful | observed | - | garbage collection makes repeated object-store reads, increasing cleanup time and request costs. |
| CAS-535 | Keep GC object checks moving in parallel | 3 | common | hot | painful | observed | - | GC can take much longer to reclaim unused objects, increasing storage costs. |


## Milestone M1 and tasks earlier marked as release blockers (45) {#m1}

| Task | Title | Rating | Sev | Reach | M1 | Blocker label | If never done |
|---|---|---|---|---|---|---|---|
| CAS-9 | Show which fsck checks ran | low | 3 | common |  | yes | an operator may mistake a limited fsck scan for a complete consistency check. |
| CAS-29 | Keep garbage collection ahead of incoming data | high | 3 | common |  | yes | busy pools can accumulate unreclaimed objects and storage costs indefinitely. |
| CAS-29.1 | Reduce GC scans of old reference logs (spec B1) | high | 4 | common |  | yes | garbage collection can take increasingly long and leave deleted data accumulating in object storage. |
| CAS-29.10 | Limit GC work per round and resume backlog promptly | high | 4 | common |  | yes | large backlogs can make GC rounds run for many minutes and delay reclamation and server fencing. |
| CAS-31 | Keep one damaged namespace from stopping all pool cleanup | low | 3 | rare |  | yes | A damaged namespace can stop cleanup across the pool, increasing storage costs until an operator repairs it. |
| CAS-32 | Provide a safe repair path for damaged CAS checkpoints | medium | 4 | rare |  | yes | checkpoint corruption can require an offline restore and stop reclamation until an operator repairs the pool. |
| CAS-41 | Update and run the three GC floor soak scenarios | none | 1 | all | yes |  | users see no direct change; the GC floor lacks these proposed soak checks. |
| CAS-94 | Reduce restart time spent loading CAS log table parts | medium | 4 | uncommon | yes |  | Deployments storing system logs on CAS can take minutes to restart. |
| CAS-95 | Verify the CAS directory-probe request reductions (#2439) | none | 1 | common | yes |  | users see no direct change, but operators lack verification that startup request bursts stay controlled. |
| CAS-107 | Give operators a measured model for GC capacity and costs | medium | 3 | common | yes |  | operators must estimate GC capacity and storage request costs themselves and may size a pool poorly. |
| CAS-108 | Require opt-in for SQL-created CAS disks | medium | 4 | uncommon | yes |  | A user allowed to create tables may connect to a shared CAS pool without an explicit operator opt-in. |
| CAS-109 | Correct the CAS format compatibility policy in public docs | medium | 3 | common | yes |  | operators may misunderstand upgrade compatibility and avoid or misplan a CAS deployment. |
| CAS-110 | Decide how operators opt in to experimental CAS disks | low | 3 | uncommon | yes |  | An operator can configure experimental CAS without a clear explanation of the opt-in. |
| CAS-116 | Measure migration to CAS and back at production scale | medium | 3 | uncommon | yes |  | operators must plan large migrations without measured time or object-store costs. |
| CAS-124 | Report referenced blobs with the wrong stored size | low | 3 | rare |  | yes | an operator can receive a clean check for a damaged blob and discover the problem later. |
| CAS-140 | Let fsck finish a complete scan of large pools | medium | 3 | common |  | yes | operators of large pools may be unable to obtain a complete integrity verdict. |
| CAS-141 | Repair undecodable GC state and explain the refusal | medium | 4 | rare |  | yes | damaged GC state stops cleanup and has no supported repair path. |
| CAS-154 | Derive safe CAS attempt and connect timeouts from the lease | medium | 3 | uncommon | yes |  | operators with incompatible timeout settings must calculate and adjust the values before the disk can mount. |
| CAS-172 | Qualify the remaining real GCS release scenarios | none | 1 | uncommon |  | yes | users do not directly notice the missing release-gate tests. |
| CAS-172.1 | Run the GCS OAuth live tests | none | 1 | uncommon |  | yes | users do not directly notice a missing OAuth test run. |
| CAS-172.2 | Decide whether to run real GCS response-loss tests | none | 1 | uncommon |  | yes | users do not directly notice the missing live fault tests. |
| CAS-185 | Decide whether queries wait for a CAS remount | medium | 4 | uncommon |  | yes | some inserts or mutation waits fail during a transient lease loss and need a retry. |
| CAS-221 | Complete a four-hour chaos soak and measure server memory | none | 1 | all | yes |  | users see no direct change; the proposed four-hour stability gate remains unproven. |
| CAS-241 | Publish CAS release and upgrade notes | medium | 3 | common | yes |  | operators may be surprised by changed commands, settings, logging, or backend behavior during an upgrade. |
| CAS-245 | Document that the bucket credential is the whole trust boundary of a CAS pool | none | 1 | all | yes | yes | users would see no further harm because the guidance is already published. |
| CAS-252 | Land the concurrent mutation ordering fix on target branches | high | 5 | common |  | yes | on an affected release concurrent mutations may silently leave rows unchanged. |
| CAS-254 | Copy file contents when moving parts off a CAS disk | medium | 4 | uncommon | yes |  | moving a partition off CAS can fail or produce invalid part files. |
| CAS-275 | Support CAS on Azure Blob Storage | medium | 3 | uncommon |  | yes | operators who require Azure must use another storage service or another disk type. |
| CAS-283 | Apply CAS S3 keep-alive settings to test configurations | none | 1 | all | yes |  | users do not directly notice missing settings in test configurations. |
| CAS-289 | Provide CAS dashboards and alerts | medium | 3 | all | yes |  | operators must build their own monitoring and may miss CAS problems. |
| CAS-289.1 | Build the CAS Grafana dashboard | medium | 3 | all | yes |  | operators must assemble their own views to diagnose CAS activity. |
| CAS-289.2 | Add actionable CAS alert rules | medium | 3 | all | yes |  | operators must create alerts themselves and may detect CAS problems late. |
| CAS-297 | Review CAS defaults and document when to change them | medium | 3 | all | yes |  | operators may use costly or poorly suited defaults without enough guidance to adjust them. |
| CAS-321.3 | Batch completed catalog removals through the hot-key lane | medium | 3 | uncommon |  | yes | heavy table churn can delay garbage collection and increase storage and catalog costs. |
| CAS-348 | Fix the live GCS generation-token assertion | none | 1 | uncommon |  | yes | users do not directly notice this test assertion. |
| CAS-386 | Protect the adopted GC seal when retaining one generation | none | 1 | rare |  | yes | the reported adopted-seal deletion is prevented by the current retention guard. |
| CAS-405 | Keep CAS writes available through a two-minute store outage | medium | 4 | uncommon |  | yes | inserts can fail during an object-store outage and applications must retry them. |
| CAS-405.2 | Wait for lease renewal instead of failing a paused write | medium | 4 | uncommon |  | yes | inserts can fail immediately during a temporary store outage even when renewal later succeeds. |
| CAS-446 | Clarify lease-related write failures after process stalls | medium | 4 | rare |  | yes | a long process stall can make inserts fail and leave operators with an incomplete explanation. |
| CAS-463 | Keep garbage collection moving during heavy table churn | medium | 3 | uncommon |  | yes | heavy table creation and deletion can delay garbage collection and increase storage use. |
| CAS-498 | Make GC rebuild usable on local object storage | medium | 4 | rare |  | yes | an operator cannot rebuild GC state on a local object store using the current procedure. |
| CAS-501 | Measure first GC completion on large migrated pools | medium | 3 | uncommon |  | yes | large migrated pools may retain unused data and incur storage costs for longer. |
| CAS-502 | Speed up fsck on pools with many objects | medium | 3 | common |  | yes | operators may wait hours or abandon integrity checks on large pools. |
| CAS-506 | Make GC rebuild usable on a stopped pool | medium | 4 | rare |  | yes | operators may have to recreate a damaged pool because the repair command cannot acquire its lease. |
| CAS-514 | Reject unsafe Ceph RGW stores or document the risk | medium | 5 | uncommon |  | yes | a Ceph RGW race may delete data that CAS still needs. |


## Closed (19) {#closed}

| Task | Verdict | Reason |
|---|---|---|
| CAS-1.4 | done | Current troubleshooting uses advancing expiry and migration requires a terminal slot; the old claims are absent. |
| CAS-10 | done | The removal alternative in AC #1 is implemented; legacy markers are separately reported. |
| CAS-29.3 | outdated | The current intent-based merge no longer reads the marker bit or has the described gate. |
| CAS-29.4 | outdated | Intent-based GC replaced the synchronous marker-confirmation gate. |
| CAS-29.7 | outdated | The etag no longer blocks cleanup; the historical share of those refusals is no longer needed for the implemented licence. |
| CAS-64 | outdated | The namespace classifier uses `cas/ns/state/`, loose files use `roots/`, and decommission selects namespace lives from the catalog. |
| CAS-82 | outdated | The flat-pause premise is gone: the pause grows by 40 ms to a 750 ms base, and decisions are capped at 100. |
| CAS-86 | done | The shared walk uses SCOPE_EXIT_MEMORY_SAFE to discard outstanding hints, including on exceptions, in Pool/CasRefProtocol.cpp:915-924. A test exercises an exception after prefetch in src/Disks/tests/gtest_cas_ref_protocol.cpp:376-387. |
| CAS-182 | done | build_key includes the resolved manifest identity in Parts/PartFolderAccess.cpp:264-278; CAS-525 records delivery. |
| CAS-230 | outdated | Materialized views are excluded from lazy loading; the target uses deferred loading. |
| CAS-245 | done | The trust section gives the rules and destructive actions in bucket-requirements.md:128-140. |
| CAS-323 | done | build_key includes the resolved manifest identity in Parts/PartFolderAccess.cpp:264-278; CAS-525 records the reachability study. |
| CAS-329 | outdated | Intent-based GC replaced the marker chain; body deletion already uses the fold’s observed token. |
| CAS-330 | outdated | The pinned-marker proposal depends on an obsolete GC design; current GC uses durable intents. |
| CAS-336 | outdated | Intent-based GC removed the legacy marker read sites; intent GETs have CASBlobIntentGet. |
| CAS-339 | outdated | The current CAS tree registers uniqApacheHLL at src/AggregateFunctions/AggregateFunctionUniqApacheHLL.cpp:162; the antalya-26.6-20261008 ref also registers it at the same file:135. |
| CAS-357 | outdated | The listed-root lookup was abandoned and slash-bearing server root IDs cannot mount. |
| CAS-384 | outdated | The current intent protocol adopts a present body without a deletion intent; `Pool/CasPartWriteTxn.cpp:399-465` has no freshness-marker branch. |
| CAS-386 | done | The prune clamps configured retention to at least two generations, protecting the adopted seal; the keep=1 regression test checks survival after a lost commit. The task’s TLA+ acceptance criterion was not verified. |


## Duplicates proposed, not closed (5) {#duplicates}

| Task | Duplicate of | Reason |
|---|---|---|
| CAS-29.5 | CAS-535 | CAS-535 describes the same pinned candidate HEAD window; current topUpHeadHints remains in CasGc.cpp:2570-2575. |
| CAS-71.4 | CAS-321.3 | CAS-321.3 covers the same lane migration with batching; it is outside this slice, so keep this task open. |
| CAS-277 | CAS-499 | CAS-499 covers the same emulated write path; keep open because the target is outside this slice. |
| CAS-313 | CAS-509 | CAS-509 covers the ordinal boundary and S07 wording; this task remains open because its unique historical details have not been merged. |
| CAS-486 | CAS-343 | CAS-343 covers the transport deadline; this task additionally records conditional multipart completion. CAS-188 covers region redirects. |


## Could not be verified (40) {#unclear}

| Task | What is missing |
|---|---|
| CAS-42 | The allocation-to-registration window exists, but current incarnation-keyed namespace lives may prevent the claimed leak. |
| CAS-63 | The historical harness is absent from cas-pr1, so current defaults and labels cannot be verified. |
| CAS-77 | The task describes a proposed CI measurement, not a current user defect |
| CAS-93 | The historical harness is absent from cas-pr1, so the current timeout implementation cannot be verified. |
| CAS-96 | The historical harness is absent from cas-pr1, so the current caller and script cannot be verified. |
| CAS-144 | The entry points exist, but code inspection alone did not establish whether a concurrent publish can lose an edge. |
| CAS-165 | The regression suite and server logs are external; the deep study says the UUID filter already exists and the space error was an insert failure. |
| CAS-222 | PR #2300 run 8: 22 failures across two ASan shards; `MemoryWorker.cpp:583` contains the fix |
| CAS-226 | Task cites approximately 19 `clickhouse-local` test failures from a poisoned checkout |
| CAS-239 | Identifiers remain, but the referenced replacement strings are missing from the task notes; individual comments need verification. |
| CAS-253 | The reported run shows wrong results, but the intermittent cause and current reproducibility are unverified. |
| CAS-254 | Inline-copy handling exists, but the current MOVE and TTL paths and payload offsets require an end-to-end check. |
| CAS-302 | The task notes report the release-line fixes and question whether `cas-gc-rebuild` remains a delivery branch |
| CAS-320 | The current fork has the fix; the current 26.6 target was not verified. |
| CAS-326 | The marker race does not apply to current intent GC; reachability on supported marker releases remains unproved. |
| CAS-335 | The test remains, but the current timeout and recurrence under load were not verified. |
| CAS-372 | The audit describes several separate late-request schedules; code still has a forward prune cursor and rebuild refuses a held lease, but the complete interleavings and current false-corruption path need verification. |
| CAS-376 | The task explicitly asks to prove or refute a safety interleaving; a complete happens-before proof was not established. |
| CAS-377 | The audit presents an inferred interleaving; caller exclusion and current code have not been proven. CAS-484 records a related stale-manifest race with unsafe remount; overlap needs an owner decision. |
| CAS-382 | The contender checks heartbeat progress at CasGc.cpp:6189–6205; whether a pulse between that read and the conditional state write still permits takeover needs an interleaving proof. |
| CAS-383 | The model guard is questioned; the actual protection or counterexample requires a full protocol proof. |
| CAS-436 | The deep study reports equivalent #2570 behavior on 26.8, but the source-to-target mapping and qualifying CI pair need verification. |
| CAS-457 | The cleanup unconfirmed-delete path has not been traced end to end; the failure schedule remains unverified. |
| CAS-464 | The server log has not been examined and no product defect or CAS connection has been established; the test still has a five-second timeout. |
| CAS-465 | The leaf traceback and matching server logs have not been read, so neither its cause nor a CAS connection is established. |
| CAS-471 | The test has both KILL QUERY and DROP DICTIONARY HTTP requests at 03985_kill_query_dict_load.sh:33 and :38; the failing request and CAS connection are unknown. |
| CAS-515 | Observed orphan rows exist in the report, but the exact causes and GC treatment remain unverified. |
| CAS-519 | The docs do not establish a real-size rehearsal; no complete inventory of past external rehearsals is available. |
| CAS-521 | A CAS-specific runbook is absent, but restart requirements vary with the credential provider and need verification. |
| CAS-529 | The shared transaction and staging paths exist; whether any production caller writes after parent commit remains unverified. |
| CAS-531 | This umbrella contains multiple independent claims; current code still has cold cursor resolution, but each item needs a separate current verification. |
| CAS-538 | The historical run is documented; current runner behavior and cause have not been verified. |
| CAS-578 | The audit describes the contention risk, but all three current probe paths have not been verified. |
| CAS-580 | The audit describes the retry tradeoff, but the complete current settling-read sequence has not been verified. |
| CAS-581 | The audit proposes a refactor; all four current checks have not been compared. |
| CAS-582 | The cancellation helpers exist in the fork; upstream PR and merge status were not verified. |
| CAS-584 | The stand reports the foreground limitation, but current foreground query-to-merge cancellation wiring has not been fully verified. |
| CAS-585 | The task itself says the two-replica behavior has not been measured. |
| CAS-587 | The historical reports identify the failures; current CI configuration and runner behavior were not verified. |
| CAS-588 | The report documents the gap at the time; current CI artifact configuration was not verified. |


## Owner questions on tasks rated high or medium (129) {#questions}

| Task | Rating | Question |
|---|---|---|
| CAS-1.3 | high | Should the gauge count the full sealed pipeline or only bodies awaiting deletion; should disks without schedulers sample it? |
| CAS-4 | high | Which alerts are required, and can strict 5xx use provider or proxy status telemetry? |
| CAS-11 | medium | Limit the first inventory to observed classes, or add a deeper GC and staging scan? |
| CAS-15 | medium | Approve the merged precommit and exact-base promotion, or retain the existing protocol? |
| CAS-20 | medium | Should the per-pool default be 2 or 4, and should disks share a local budget? |
| CAS-21 | high | What default should operators use? |
| CAS-29.1 | high | How should rare missing or malformed off-chain logs be detected without a global scan? |
| CAS-29.5 | high | Consolidate the historical rejected approach and GCS investigation into CAS-535? |
| CAS-29.10 | high | Which current GC phases must be cuttable, and what overshoot target is achievable for mandatory work? |
| CAS-29.12 | medium | Should a measured timing win replace the original 50% GET reduction criterion? |
| CAS-32 | medium | Should the first repair restore trusted same-life checkpoint bytes offline, or reconstruct without a trusted backup? |
| CAS-46 | medium | Should an explicit GC command return a cleanup exception after its fold has committed? |
| CAS-54 | medium | Should the latency bound cover only scheduled GC, or also waits for manual GC and FSCK? |
| CAS-55 | medium | Should `timeout_overflow_mode=break` return a partial row while THROW preserves its exception? |
| CAS-56 | medium | Which trusted authority should restore a live checkpoint? |
| CAS-71 | medium | Which phase B items are justified by a current matched workload? |
| CAS-71.2 | medium | Does the current workload meet the p90 queue-wait gate? |
| CAS-71.3 | medium | Should pacing be implemented after measuring current catalog traffic, or should checkpoint coalescing be preferred? |
| CAS-78 | medium | Should the target include ASan validation as well as Release? |
| CAS-80 | medium | Should packed skip indexes be included, and how should once-per-name logging be bounded? |
| CAS-94 | medium | Which mitigation should be chosen after measuring a current deployment? |
| CAS-95.3 | medium | Should the one-GET budget include genuine cold Live admission, and what is the cleanup target? |
| CAS-107 | medium | Which releases and providers should the model cover, and what forecast errors are acceptable? |
| CAS-108 | medium | Is a dedicated grant also required? |
| CAS-112 | medium | Is earlier refusal worthwhile before encrypted CAS support lands? |
| CAS-115 | medium | Which clickhouse-backup version and remote backend should define embedded-mode support? |
| CAS-116 | medium | Which disk pair, provider and pinned build should qualify the deployment gate? |
| CAS-117 | medium | Must future incompatible generations support rolling activation, or is offline conversion acceptable? |
| CAS-129 | medium | Must independent encrypted writes deduplicate, or is reuse within an encryption domain enough? |
| CAS-133 | medium | Which supported gc/state generations require compatibility for the new advisory identity? |
| CAS-140 | medium | Are the 29–31 GiB and 183 GB figures from the same run? |
| CAS-141 | medium | Determine whether repair requires fenced offline recovery or an online interlock; establish how holds and outstanding requests are protected. |
| CAS-149 | medium | Should the last table drop automatically unmount an unpinned inline disk? |
| CAS-149.1 | medium | Choose bounded retry, degraded start, or both, including the required-disk boundary. |
| CAS-154 | medium | Keep 5000 ms as the default with opt-in auto, or make auto the default? |
| CAS-155 | medium | Should startup scheduling use a CAS-only fork hook or a generic upstream design? |
| CAS-165 | medium | Can the owner provide the regression repository and retained server logs? |
| CAS-169 | medium | Should 503 counts include all responses, or only the modeled `SlowDown` code? |
| CAS-179 | medium | Should unresolved plain-object, catalog and blob writes be addressed in the same effort? |
| CAS-180 | medium | Does the live rollback diagnostic still allocate outside a protected boundary? |
| CAS-181 | medium | Should query cancellation end waits despite the current owner contract, and should SQL BREAK semantics be included? |
| CAS-184 | medium | Should persistent unreadability remain wedged with an operator signal, or have a separate recovery policy? |
| CAS-185 | medium | Should queries wait for remount, and should kill and timeout end that wait? |
| CAS-188 | medium | Require a resolved regional configuration now, or wait for the transport deadline in CAS-343? |
| CAS-209 | medium | Which release lines beyond 26.8 should receive the backport? The 26.6 freeze note excludes it. |
| CAS-241 | medium | Which release record and upgrade interval should the announcement cover? |
| CAS-248 | high | Should the count include the newer request retry-later helper, and count helper invocations or affected callers? |
| CAS-249 | medium | Should residency have a separate counter and trace, or trace only? |
| CAS-252 | high | Has the current equivalent fix and its regression test landed on 26.6 and upstream? |
| CAS-254 | medium | Does the current same-endpoint move use the corrected copy path for inline and blob payloads? |
| CAS-255 | medium | Should the guarantee also cover cold restart, which needs durable evidence of earlier persistence? |
| CAS-257 | medium | Should the one-build repoint seam from CAS-15 ship with this fix? |
| CAS-264 | medium | Is predecessor-epoch cleanup and inventory sufficient, or must same-epoch lost deletes also be reclaimed? |
| CAS-266 | medium | Must readers accept arbitrary noncritical extension keys within existing byte caps? |
| CAS-269 | medium | Which shard counts are deployed, and how should existing pools above the chosen limit be handled? |
| CAS-275 | medium | Should Azure be supported, and should the provider-neutral layer come first? |
| CAS-276 | medium | Which filesystems and migration path should the first release support? |
| CAS-278 | medium | Should local pools gain restart-stable publication identities, or keep conservative state until the POSIX backend replaces them? |
| CAS-279 | medium | Which behavior should each remaining call site use? |
| CAS-284 | high | Agree on the current intent-lifecycle request cost target. |
| CAS-284.2 | medium | Is the live GCS performance and cost benefit worth a new JSON batch transport? |
| CAS-284.5 | high | Agree on an intent-era request target and whether legacy marker backport is needed. |
| CAS-289.2 | medium | Which injected fault should demonstrate each distinct lease, connectivity and 5xx alert? |
| CAS-289.4 | medium | The owner deferred the metric decision on 2026-10-08; should it proceed? |
| CAS-289.6 | medium | Should inventory reflect physical scans or fold observations, and should trusted reuse have a separate series? |
| CAS-290 | high | If the scoped cuts miss 50%, should the target change or another event family be reviewed? |
| CAS-295 | medium | How should the operator explicitly request pool creation? |
| CAS-296.1 | medium | Should the first version accept inline disk declarations, and should it support ON CLUSTER? |
| CAS-297 | medium | Which release needs the sign-off: 26.8 only or both 26.6 and 26.8? |
| CAS-299 | medium | Should the counter cover client operations only or higher-level operations including streamed retries and CAS reissues? |
| CAS-304 | medium | Should an explicit cache alias return the base disk name or the requested alias? |
| CAS-320 | medium | Is the adapted 26.6 backport safe enough under the release freeze, and is it still absent there? |
| CAS-321.5 | medium | Should the first deliverable target unchanged-catalog reads only, or also require bounded create/drop cost? |
| CAS-321.10 | high | Should the remaining work focus on replicated metadata costs under 26.8? |
| CAS-334 | medium | Which marker-based releases should receive this fix before migration? |
| CAS-337 | medium | Should bounded dispatch ship before the shared deadline, and which release lines need it? |
| CAS-343 | high | Should the first increment guarantee both timely return and a last-send bound, and how will late store application be addressed? |
| CAS-347 | high | Should this declined proposal be closed, or retained for reconsideration? |
| CAS-352 | medium | Should confirmed absence only terminalize the disk, or also request graceful server shutdown? |
| CAS-355 | medium | Which safe combination of parallel observation and test budget should be pursued? |
| CAS-358 | medium | Should the shipped cadence replace the original stage 1 acceptance criteria? |
| CAS-381 | medium | Should the fix guard fence re-arming or include terminal intent in admission? |
| CAS-385 | medium | Which residuals are accepted, and which require prevention? |
| CAS-393 | high | Should the first release support mixed CAS and non-CAS part placement? |
| CAS-397 | medium | Is documenting the residual sufficient, or should multipart work and cleanup have a hard bound? |
| CAS-398 | medium | Keep adaptive caps on control retries or disable them for every single-attempt clone? |
| CAS-405 | medium | What restart-time budget should constrain the two-minute outage goal? |
| CAS-405.2 | medium | Should a stopped query interrupt the proposed lease-renewal wait? |
| CAS-410 | medium | Should migration audit be durable in system.cas_log or structured CLI output? |
| CAS-417 | medium | Must recovery remove the exact landed ref, or may it finish after proving that the same move committed? |
| CAS-419 | medium | Should remote freeze preserve the source format or convert it? |
| CAS-424 | medium | Which provider and versions justify qualification, and can any design safely fence delayed requests? |
| CAS-425 | medium | Should cache errors propagate, or is an explicit scoped origin retry allowed? What reuse and footprint thresholds justify a pilot? |
| CAS-427 | medium | Should proven post-claim owner mismatch also become terminal in this change? |
| CAS-429 | medium | What source-liveness contract permits durable rename outside the lock? |
| CAS-438 | medium | Should the remaining CAS-versus-S3 comparison be retained after the test workaround? |
| CAS-446 | medium | At the 40 s default, should CAS-405.3 or CAS-185 address the short-stall failure? |
| CAS-447 | medium | Does a representative long-lived production table reach the same buildup? |
| CAS-454 | medium | Should terminal-first ordering be the chosen remedy, and should CAS-542 be handled together? |
| CAS-456 | medium | Should supported stores guarantee a qualified application bound, or should the catalog gain a revision? |
| CAS-462 | medium | Should the two pre-decision waits be bounded while publisher settlement remains a join? |
| CAS-463 | medium | Is a batched drain sufficient, or must the same round fold with known remaining debt? |
| CAS-463.1 | medium | May an erase with an unknown sent outcome abort while only conclusively settled contention continues? |
| CAS-472 | medium | Change both defaults to 999 while preserving explicit budgets, or cap all effective pages at 999? |
| CAS-477 | medium | Is existing wait logging sufficient for a long lease, or is periodic progress needed? |
| CAS-482 | medium | Should the owner reopen the shelved design, and with which restart target and safety guarantees? |
| CAS-483 | medium | Which stores and clock guarantees should qualify for age credit? |
| CAS-484 | medium | Retain the setting under an exclusive-owner contract, and should protocol protections be separate work? |
| CAS-486 | medium | Should CAS-343 absorb the multipart case before this task closes? |
| CAS-490 | medium | Keep the stop-all procedure, or require rolling support for the generation-3 release line? |
| CAS-491 | medium | If parallel reads miss the latency target, may pass 1 defer destruction to meet a deadline? |
| CAS-498 | medium | What opening mode protects against a second mount while allowing administrative writes? |
| CAS-501 | medium | Does current read-ahead meet the first-reclaim target on real GCS? |
| CAS-506 | medium | How should an unreadable manifest of a stopped writer be handled? |
| CAS-508 | medium | Should a later destination accept an earlier source confirmation covering both durable precommits? |
| CAS-514 | medium | Should CAS reject Ceph RGW at mount, or document it as unsupported? |
| CAS-518 | medium | What preparation and recovery procedure is safe after M6? |
| CAS-519 | medium | Has a real-size restore into a new pool been rehearsed, and is pool-level backup in scope? |
| CAS-520 | medium | What is the tested order after an unclean machine failure? |
| CAS-521 | medium | Which credential providers refresh credentials without restarting, and what happens to mount leases during rotation? |
| CAS-523 | medium | Should remaining work be merged into CAS-341, including the read-only S3 inner retry? |
| CAS-524 | medium | Should the remaining stalled-attempt work be tracked only in CAS-343, leaving this task for dead-client detection? |
| CAS-529 | medium | Can a production caller write projection metadata after the parent transaction commits? |
| CAS-531 | medium | Split the independent findings into separately verifiable tasks, retaining the CAS-527 overlap? |
| CAS-535 | high | Merge the pinned-candidate portion with CAS-29.5 while preserving pending-row and sweep work? |
| CAS-539 | medium | Does any MergeTree caller continue a transaction after finalize fails? |
| CAS-564 | medium | Which remaining reported cases still contradict current code and need correction? |
| CAS-585 | medium | Does Keeper mutation removal stop a running task on the other replica, and when? |
| CAS-589 | medium | Which of saturation, store 503 responses, or the proxy caused the delay? |
