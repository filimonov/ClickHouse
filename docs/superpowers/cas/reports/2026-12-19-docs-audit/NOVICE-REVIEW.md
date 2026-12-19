# Novice review of the CAS documentation

Role: engineer with one year on a small ClickHouse cluster, no source code, one working day, documentation snapshot only. Citations are `page.md:line` in `snapshot/docs/en/antalya/cas/` (system table pages not opened). The diary is in `novice/DIARY.md`.

## 1. Verdict

No, I could not have deployed this on two servers with an S3 bucket in one day from these docs. In about an hour I would have a working single-server demo on a local folder (the quick start is good). In a day I would probably have a single server on S3 if my cloud admin guessed the IAM policy (none is given). The second replica, the first failed INSERT, a dead server and the 26.6 to 26.8 upgrade I could only do by guessing or by re-reading three pages that disagree on details. The pages mix a beginner path with protocol internals: the settings reference has table cells of 300 to 400 words, the bucket page is about a third GCS, and the "migration" page holds five unrelated topics. I would tell my manager that CAS is "experimental" (index.md:18), that I can pilot it, and that I cannot yet explain how to run it.

## 2. The 20-minute test

I read `index.md` (1,733 words), `quick-start.md` (1,329) and `bucket-layout.md` (1,693): about 4,750 words, then stopped. Answers written without looking back:

| Question | My answer |
|---|---|
| What is CAS | A disk type for MergeTree on S3. Each big part file is stored once, named by its hash. Many servers share one bucket path. A cleaner (GC) removes unused files. All bookkeeping is in the bucket, so Keeper is not needed. |
| Problem it solves | Replicas and tables share bytes instead of each keeping a copy, without the zero-copy locks. Probably a lower S3 bill. |
| When NOT to use | It is experimental. The store must enforce conditional writes. I cannot give it its own bucket path. I need ClickHouse-side encryption. I only have Azure. |
| What it costs | Extra S3 requests for GC and leases. Space comes back late. Interfaces may change. A dedicated bucket path. |
| Still not understood | What a pool, ref, namespace, precommit and "mount" are. Whether replicated tables need anything special. Whether Keeper is needed or not. How much it costs in requests. How I know it is healthy. |

Check against the docs, what I got wrong and why the docs let me:

- **"No Keeper needed."** Wrong. `index.md:16` says "`CAS` keeps no state in `Keeper`." The qualification is 31 lines later, `index.md:47`: "`ReplicatedMergeTree` still uses `Keeper` for its replication log." The first bullet is the one a newcomer remembers.
- **"Lower bill."** Overstated. The docs say "Partly" (`index.md:49`), but the sentence "Many servers can share one bucket path. Large files with the same hash ... are stored once" (`index.md:15`) reads like a promise. Only identical files are shared, not identical rows (`index.md:48`). I only understood that on the second read.
- **"Put it on any table."** Wrong. `index.md:71` says "Put `CAS` on a cold tier" and keep hot data elsewhere. The quick start (`quick-start.md:38-46`) builds a policy with `CAS` as the only volume, and nothing says that this is a demo shape.
- **"Experimental" meant "maybe a flag."** I looked for a setting to enable it. None is mentioned, and the docs never say whether one is needed.
- **Missed:** the GC leader, one server at a time (`bucket-layout.md:137`), and that a server must keep its `uuid` file (`quick-start.md:59`). Both are in the 4,750 words but hidden in long cells.
- **Right:** the storage-room table (`index.md:26-33`) gave me the right picture in two minutes. "Space comes back some time after `DROP`" (`index.md:40`) stuck.

## 3. The thirteen tasks

| # | Task | Result | Confidence | Main obstacle |
|---|---|---|---|---|
| a | Bucket and credentials | Found with pain | Think so | No checklist and no IAM policy; 4,600-word page about HTTP internals and GCS |
| b | Minimal config, table, check | Found (local), found with pain (S3) | Sure (local), think so (S3) | S3 block is at the bottom; policy not shown; three "recommended" shapes |
| c | Second server as replica | Not found | Guessing | No `ReplicatedMergeTree` example anywhere in user pages |
| d | Morning health check | Found with pain | Think so | "Five checks", "three bad states" (there are four), plus "two more" on another page |
| e | Bucket keeps growing | Found with pain | Think so | Causes on three pages; the troubleshooting row misses FREEZE and soft delete |
| f | Dead server | Found with pain | Think so | Two pages; "wait" with no upper bound; many preconditions |
| g | Backup and restore | Found | Sure | Page opens with what is not implemented |
| h | Plain S3 to CAS and back | Found with pain | Guessing for S3 | Only a local-disk example; page called "Migration" holds five topics |
| i | 26.6 to 26.8 upgrade | Found with pain | Think so | Procedure split over three pages; "one at a time" vs "stop every server" |
| j | Settings to touch / never touch | Found with pain | Think so | No "never touch" list; defaults in 400-word cells |
| k | Two INSERT errors | Found | Think so | Advice is "reconcile each block"; many internal words |
| l | S3 request cost vs plain S3 | Not found | Guessing | No comparison; numbers sit in architecture pages |
| m | Nine terms | Found with pain | See 3m | `fold` is not defined for users at all |

### 3a. What I need from the bucket and credentials

Path: `quick-start.md` "Before you start" (:15-18) -> `bucket-requirements.md` (whole page) -> `bucket-layout.md#never-touch`.
Answer in my words:

- AWS S3 is the validated store (`bucket-requirements.md:259`: "AWS S3 | ✓").
- A path inside the bucket only this pool uses, overlapping no other pool (`:144`: "no shared, parent or child prefix").
- Versioning never enabled (`:162`: "use a bucket where versioning has never been enabled"). Soft delete off (`:126`, and "not verified at mount").
- No lifecycle rule except `AbortIncompleteMultipartUpload`; the XML is at `:89-98`. No Object Lock, replication or sync (`:147`).
- Credential rights on the prefix: `s3:GetObject`, `s3:ListBucket`, `s3:PutObject`, `s3:DeleteObject` (`:177-178`). Without list, a missing key answers 403 and every blob reuse fails (`:110`).
- Prefix at most 668 bytes (`quick-start.md:189`).
- Access key in the disk XML (`quick-start.md:180-181`).

Confidence: think so. Obstacles:

- No single checklist. I assembled the list from seven places.
- No IAM policy. `bucket-requirements.md:180`: "Whether a particular IAM policy suffices was not exercised." I must write JSON and hope.
- `:12-16` starts with a "capability probe" before saying what I must do.
- The table at `:20-34` lists HTTP headers (`If-None-Match: *`, `UploadPartCopy`). I cannot map that to AWS settings.
- The "Request rate" section (`:186-247`) is about Google Cloud Storage but sits under a generic title. I read 800 words before I found out.
- "Soft delete is an operator precondition" (`:124`): operator of what? On AWS S3, soft delete does not exist. The section reads as GCS-only without saying so.

### 3b. Minimal configuration, table, check

Path: `index.md` -> `quick-start.md` steps 1-6 and "Use an S3 bucket instead" (:167-193) -> `configuration.md#disk-config`.
Commands I would run (S3): add this to `config.d/cas.xml`, restart, then check.

```xml
<clickhouse><storage_configuration>
  <disks><cas_s3>
    <type>object_storage</type><object_storage_type>s3</object_storage_type>
    <metadata_type>cas</metadata_type>
    <cas_server_root_id>server-1</cas_server_root_id>
    <endpoint>https://bucket.s3.amazonaws.com/cas/</endpoint>
    <access_key_id>...</access_key_id><secret_access_key>...</secret_access_key>
    <http_keep_alive_timeout>30</http_keep_alive_timeout>
    <http_keep_alive_max_requests>10000</http_keep_alive_max_requests>
  </cas_s3></disks>
  <policies><cas_s3><volumes><main><disk>cas_s3</disk></main></volumes></cas_s3></policies>
</storage_configuration></clickhouse>
```

```sql
CREATE TABLE events_s3 (event_date Date, event_id UInt64, payload String)
ENGINE = MergeTree ORDER BY event_id SETTINGS storage_policy = 'cas_s3';
INSERT INTO events_s3 VALUES ('2026-08-04', 1, 'hello');
SELECT disk_name, state, is_read_only FROM system.cas_disks;
SELECT name, disk_name FROM system.parts WHERE table = 'events_s3' AND active;
SELECT disk_name, state, is_leader, last_round_status FROM system.cas_gc;
```

Confidence: sure for the local folder version (copy, paste, expected output given). Think so for S3. Obstacles:

- The S3 block is after "Step 6. Clean up" (`quick-start.md:149-167`), where I had already mentally finished. "Do this while the disk still points at the local folder" (:151) confused me.
- The policy `cas_s3` is described in a sentence (`:171`), not shown.
- Three shapes are called right: single disk, no cache (`quick-start.md`); cache disk "recommended" (`configuration.md:16-22`); CAS as a cold volume (`index.md:71`, `migration.md:54-64`).
- I looked for a feature flag. The docs say "experimental" but never say if a setting is needed.
- `quick-start.md:56` row `cas_server_root_id` is 90 words and includes "The code enforces the 255-byte maximum without stating a reason." I have not read the code.

### 3c. Second server as a replica of the same table

Path: `index.md` (:82-84), `quick-start.md:187`, `tuning.md:22`, `architecture/replication.md`, grep for "ReplicatedMergeTree" over the user pages.
My answer (partly from my own background, which I mark as gap):

- Must differ: `cas_server_root_id` (`quick-start.md:56`: "different on every server that shares the pool"). The `/var/lib/clickhouse/uuid` file must not be copied (`quick-start.md:59`). Cache and scratch paths are local.
- Must be the same: `endpoint` (same bucket and path), a credential with the same rights, `cas_blob_hash` (`tuning.md:52`: otherwise `CAS pool blob_hash mismatch`), token dialect (`bucket-requirements.md:120-122`).
- Table DDL, Keeper path, macros, same policy name on both servers: **not in the docs**. I would use my own knowledge of `ReplicatedMergeTree`, which the role forbids filling in.
- Check: `system.cas_pool_members` should show two `Live` rows (`quick-start.md:165`, `health.md:58-84`).
- `execute_merges_on_single_replica_time_threshold` above the usual merge time (`index.md:80`).

Confidence: guessing. Obstacles:

- No replica walk-through. `ReplicatedMergeTree` is named in `index.md`, `tuning.md:35` and architecture pages only.
- `{replica}` is the example value in `configuration.md:32,293` and `migration.md:39`, while `quick-start.md:56` and `tuning.md:22` say "Use a literal, stable value" and `quick-start.md:187` warns about a missing macro. I do not know which to use.
- "A fetch moves the manifest ... It does not upload the large files again" (`index.md:46`). Who triggers the fetch, and when does the second server see data? Not said.

### 3d. Healthy every morning: three things

Path: `index.md` map -> `operations/health.md`.
My three: (1) `system.cas_disks` is `Live`, not read-only, write admission above 0 (check 1, `health.md:32-56`); (2) exactly one server has `is_leader = 1` in `system.cas_gc` and its `last_success_time` is recent (check 3, `:86-113`); (3) garbage does not pile up, `blobs_condemned_oldest_age_rounds` small (check 5, `:134-163`). I would add members (check 2) if I had more than one server.

Confidence: think so. Obstacles:

- The page promises five checks and "three common bad states" (`health.md:2`) but has four bad states (A at :165, B :222, C :258, D :329).
- `monitoring.md:17-19`: "The five checks ... Two more checks suit a monitor." That is seven.
- Log tables `system.cas_log` and `cas_gc_log` need config that a minimal setup lacks (`health.md:14`, :393-410), and the quick start never enables them. Check 4 fails with `UNKNOWN_TABLE` on my fresh server.
- No single query or script to run each morning.

### 3e. The bucket keeps growing after dropping tables

Path: `troubleshooting.md` row at :26 -> `health.md` bad state B (:222) -> `bucket-layout.md#who-deletes` (:135-149) -> `troubleshooting.md#dropped-tables-waiting` (:65) and `#outdated-parts-hold-bytes` (:212).
What I would run and do:

```sql
SELECT disk_name, state, is_leader, last_round_status FROM system.cas_gc;           -- Stopped?
SELECT namespaces_removing, namespaces_stuck_removing, namespaces_removing_oldest_age_rounds FROM system.cas_gc;
-- outdated parts: query at troubleshooting.md:221-228
```

Then: if `Stopped`, find who ran `SYSTEM CAS GC STOP` (`health.md:237-243`) and `SYSTEM CAS GC START 'cas'` only on the servers meant to run. Otherwise wait for `old_parts_lifetime` (8 minutes) plus several GC rounds, and measure with `SYSTEM CAS FSCK cas` (`health.md:163`).
Confidence: think so. Obstacles:

- The causes are on three pages. `bucket-layout.md:145-149` lists two I would not have found in troubleshooting: a `FREEZE` snapshot that still uses blobs and S3 soft delete. The row at `troubleshooting.md:26` lists neither.
- The "what to do" is mostly "wait". I did not find a clear rule for when waiting becomes a problem.
- `SYSTEM CAS FSCK` "lists the whole pool" and is "run rarely on a big pool, not during an incident" (`health.md:163`). How big is big?
- Words: "condemned", "garbage_share", "rounds", "intent".

### 3f. A server died and will not come back

Path: `health.md` "Bad state C" (:258-327) -> `migration.md#decommission` (:579-657) -> `troubleshooting.md` rows :44-45.
Answer:

1. Check the id (`health.md:273`: query `system.cas_pool_members`).
2. Wait until its slot is `Terminated` or `Fenced`. A hard-killed server is `Expired` first. Fencing is done by a GC round, "52 s with the defaults ... no fixed upper bound" (`migration.md:644-647`).
3. Run once, on one surviving server: `SYSTEM CAS DROP POOL MEMBER 'replica-2' FROM DISK 'cas';` (`health.md:282`).
4. Expect `Retired` with `is_retirement_verified = 1`. Do not run again (`health.md:286`).

Must not: use `ON CLUSTER` (`health.md:276`); delete the `mount` object to force it (`migration.md:642`); run it if another member id starts with `<id>/` (`health.md:277`); repeat it except under the rerun rule (`migration.md:685-707`); delete bucket objects by hand; restart a server with the same id unless I accept an empty rejoin (`health.md:274`).
Confidence: think so. Obstacles:

- Step 2 has no action. What do I do while the slot is `Expired`? `SYSTEM CAS GC RUN` can trigger the fence, but "two back-to-back runs do not fence" (`migration.md:647-649`). That detail is not on the health page.
- I do not know what "the tables it owned" means for a replicated table that the surviving replica also has. `health.md:285` says "Blobs that other servers use stay." I would not have run it on production without asking.
- Precondition 5 (`:277`) tells me "If the pool could hold ids with `/`, do not remove the id and escalate". I have no way to know whether my pool could.
- Dead server may also hold a lease that stops the 2nd server's GC? Not answered.

### 3g. Backup and restore a table

Path: `index.md` map -> `operations/backup.md`.
Answer (`backup.md:20-23`):

```sql
BACKUP TABLE t TO S3('https://bucket.s3.amazonaws.com/backups/b1', 'key', 'secret');
RESTORE TABLE t AS t_restored FROM S3('https://bucket.s3.amazonaws.com/backups/b1', 'key', 'secret');
```

Destination must not be a CAS disk (`:25`, `:160`), database must be `Atomic` (`:29`). Do not use `FREEZE` as a backup (`:129-137`).
Confidence: sure. Obstacles:

- The page opens with what is not implemented (`:15-16`: "`snapshot` / `mirror` / `fetch` / `restore` — is designed but not implemented"). A reader who wants backup sees "not implemented" first.
- Section "What holds the data during a backup" (:33-46) explains pointers in memory. As a user I only need: "do not restart the server during a backup."
- Several details need S3 internals (5 MiB limit, `UploadPartCopy`, `s3_allow_multipart_copy`, :73-98).
- The backup is full-size: "its size follows the logical files" (`:143`). No statement about what that costs in storage.
- Nothing about a replicated table (backup on which replica?) and nothing about restore time.

### 3h. Move a table from plain S3 to CAS, and back

Path: `index.md` map ("Move data onto `CAS`") -> `migration.md#add-disk`, `#move-partition`, `#rollback` (:18-166).
Answer: add the CAS disk to the table's policy as another volume (`migration.md:20-68`), widen the policy of the table with `ALTER TABLE ... MODIFY SETTING storage_policy = '<new>'` (`:77-81`, the new policy must contain all old volumes and disks), then per partition:

```sql
ALTER TABLE events MOVE PARTITION '2026-08-04' TO DISK 'cas_cache';
-- back:
ALTER TABLE events MOVE PARTITION '2026-08-04' TO DISK 'local_disk';
```

Confidence: guessing for plain S3, think so for the commands. Obstacles:

- The only example moves from a `local` disk (`migration.md:31-34`), not from plain S3. I do not know whether data goes through the server or is copied inside S3, how long it takes, or what it costs. `migration.md:106-107` says it "uploads each part's files as content-addressed blobs", so I assume through the server.
- The page named "Migration" also holds the generation-4 migration (:229), lease upgrade (:168), system table columns (:453-578) and member removal (:579). The map in `index.md:126` says "Move data onto `CAS`, or remove a server from a pool": it hides the other two.
- Nothing for tables without partitions, for `MOVE PART`, for a loop over many partitions, or for `ReplicatedMergeTree` (does the other replica need to move too?). Nothing on the zero-copy settings I might have enabled on plain S3.
- "Back" is shown only to a local disk. After moving back, the CAS blobs are not removed until GC rounds (`:160-162`): I would worry about the cost.

### 3i. Upgrade from 26.6 to 26.8

Path: `index.md:110` -> `configuration.md#upgrading-from-26-6` (:583-591) -> `migration.md#migrate-generation-4` (:229-440), also `migration.md#upgrade-lease-default` (:168), `configuration.md#upgrading-lease-defaults` (:526).
Answer:

1. Run `cas-fsck` with the 26.6 build and fix hard findings (`migration.md:234-237`).
2. Grant `GET`, `LIST`, conditional `PUT` and `DELETE` on `<pool>/blob-intents/` (`:238-240`, `:275-295`).
3. Stop every server and every tool of the pool (`:241`). This is downtime.
4. Run `clickhouse-disks --config-file config.xml --disk cas --query 'cas-migrate-pool'` (`:246-248`), presumably from the 26.8 package.
5. Start 26.8 servers after the line `M8: the pool is migrated: servers of this build may start now` (`:250-251`). Keep the `uuid` file and the old `cas_server_root_id` (`:253-255`).
6. No rollback after step M6 (`:312-326`).

Confidence: think so. Obstacles:

- Three pages carry the procedure, and they contradict each other:
  - `migration.md:178`: "Upgrade the servers one at a time." `configuration.md:587`: "There is no per-server switch and no mixed-version operation." `configuration.md:488`: "Builds that support generation 4 can share the pool during the sweep schedule rollout."
  - `migration.md:176`: "Set `cas_mount_lease_ttl_ms` to `30000` ... This pin is required, not optional." Does that apply to me, if I stop all servers anyway?
- The 40 s lease section (`migration.md:168-183`, `configuration.md:526-581`) talks about "the 26.8 line, before the merge of ... pull request 2805". I have no builds from that line.
- Words: "reader generation", "floor", "M1 to M9", "legacy markers", "fold seal", "token dialect". The 9-row M1-M9 table (:299-308) is for experts.
- Nowhere do I find a single "total expected downtime" figure for my case: `--grace-seconds` default 120 plus "one mount lease" (:342-343).

### 3j. Settings: which to change, which never, where is the list

Path: `configuration.md` ("every setting", :12) and `tuning.md` ("settings that matter", :18-36).
I would change: `cas_server_root_id` once; `cas_blob_hash` before the pool exists (`tuning.md:42`); the two `http_keep_alive_*` keys (`tuning.md:33-34`); `min_bytes_for_wide_part` on the table (`tuning.md:60-63`); a cache disk if the bucket is far (`tuning.md:123`); `cas_scratch_path` capacity (`configuration.md:158-163`); `execute_merges_on_single_replica_time_threshold` for replicated tables.
I would never touch: `cas_gc_enabled = false` (`tuning.md:29` "Never in production"); `cas_unsafe_remount_no_delay` (`configuration.md:127`); `skip_access_check` (`:113`); `cas_gc_shards` after creation (`:117`); GC budget settings (`:317-346`; "Leave it at `0`", :345); `cas_blob_hash_allow_new` (one-way, :111); `cas_allow_packed_parts` (experimental, :112).
Where is the list with defaults: `configuration.md:104-128`, `:330-346`, `:615-618`; shorter in `tuning.md:20-36`.
Confidence: think so. Obstacles:

- There is no "never touch" list. I built it from words like "debugging aid", "unsafe", "leave it" scattered in cells.
- Table cells with 300 to 450 words: `configuration.md:123` (`cas_gc_io_concurrency`), `:124`, `:125` (`cas_request_window_ms`). I stopped reading each after about 60 words.
- `configuration.md:101-102`: "any setting below may change semantics, change its default, or disappear entirely before release." Reads as if it has not been released.
- `tuning.md:12`: "Most pools need only two decisions: the hash and the part size." The same page lists keep-alive as "Set `30`" and `quick-start.md:188` says to keep both keys. That is three.
- `cas_blob_hash` value is `cityhash128` in settings and `ch128` in bucket keys (`bucket-layout.md:61`). Not linked.

### 3k. An INSERT failed with a CAS error (two situations)

Path: `health.md` "What to do with a failed insert" (:205-220), `troubleshooting.md#cas-commit-errors` (:246-285), table :17-25.

1. Code 210 `NETWORK_ERROR` with `was not sent: the mount lease has too little time left` (`troubleshooting.md:21`). Meaning: writes are paused because the lease is short. Do: check `state` and `last_lease_renewal_error` in `system.cas_disks`, fix the path to the store, retry after the disk is `Live` (`health.md:185-190`). But `health.md:207`: "Do not retry an `INSERT` only because it failed."
2. `outcome is unknown` (`troubleshooting.md:263`). Meaning: the write may still land. Do: wait until the disk is `Live`, compare the table with the source, on `ReplicatedMergeTree` also look in `detached/ignored_<part>` (`health.md:215`).

Also: `TOO_MANY_PARTS` (`troubleshooting.md:29`, :168).
Confidence: think so. Obstacles:

- Advice for the second case is "reconcile each source block against the table, the detached parts and the deduplication state" (`health.md:218`). For a batch of millions of rows, I cannot. No recipe such as "use an idempotent insert with a deduplication token".
- Code 210 `NETWORK_ERROR` covers everything (`troubleshooting.md:248-250`); only the phrase tells the cases apart.
- Internal words in user-facing rows: "ref-log txn", "wedged lane", "needs-recovery lane", "successor's tombstone", "precommit step".

### 3l. S3 request cost compared with a plain S3 disk

Path: `index.md:49` ("`GC`, leases and logs send extra requests"), `monitoring.md#reading-cas-requests-total`, grep for "cost" and "requests".
What I found: per blob, first creation is a `HEAD` plus a `PUT`; reuse is a `HEAD` and an intent `GET` (`architecture/blob-protocol.md:118-124`); a blob created once, reused `k` times and reclaimed costs `7 + 2k` requests (`:130-131`); reading costs one ranged `GET` per column file per part open (`architecture/read-path.md:24-28`); a mount lease renews every 10 s (`index.md:33`). Measure with `cas_requests_total` (`monitoring.md:258`) and `system.blob_storage_log`, but "None of these equals the provider's billed requests; use the provider's usage report for cost" (`monitoring.md:275`). By my own arithmetic (not in the docs) the lease alone is 8,640 `PUT` per server per day.
Confidence: guessing. Obstacles: no comparison with a plain S3 disk, no per-INSERT figure, no GC cost per round for my size (it exists on the 1,400-line GC page), and nothing like "expect about N times the requests".

### 3m. The nine terms

| Term | First used | Defined | Could I explain it to a colleague? |
|---|---|---|---|
| manifest | `index.md:14` | `index.md:30`: "Each part has a manifest. It lists the blobs of the part." | Yes: a per-part file list, small files inside. |
| blob | `index.md:28` | same row: "one object ... name is the hash of its bytes" | Yes. |
| pool | `index.md:15` ("same pool") | `health.md:18`: "all objects under one bucket path" | Yes, but only after the health page. Not defined in the overview. |
| namespace | `bucket-layout.md:53`; `troubleshooting.md:28` | `architecture/namespaces.md:12`: "the opaque, per-table, per-server-root string" | Barely: "one per table, and a dropped table keeps one until GC removes it". |
| server root | `quick-start.md:34` (`cas_server_root_id`) | `architecture/mounts-and-leases.md:15`: "the identity" | Yes for the id (a server's name in the pool). "Root" is never explained. |
| mount lease | `index.md:33` | `health.md:19` ("lease") and `architecture/mounts-and-leases.md:118` | Yes in one sentence. "Mount" itself (mounting a pool) is never explained. |
| fold | `bucket-layout.md:51` ("fold coverage") | Not defined in a user page. The architecture pages use it from the start (e.g. `garbage-collection.md:22`). | No. |
| precommit | `index.md:37` | `architecture/part-lifecycle.md:11-12` only as a step name | Partly: "a durable note written before the blobs go up". The docs never say that. |
| intent | `quick-start.md:161`; `bucket-layout.md:30` ("GC notes") | `architecture/blob-protocol.md:153`: "the warning `GC` leaves before it deletes a body" | Yes after the architecture page. In user pages it is used as if known. |

## 4. Glossary gaps

Terms used in the five pages, no explanation and no link at first use. Format: term - first use.

`index.md`
- `GC` (:17; "cleaner" appears only in the table at :32, and the letters are never spelled out); pool (:15); hash (:14, which?); ref (:31: "Refs point part names to manifests ... immutable log records"); "lease and catalog objects" (:31); precommit (:37); conditional writes (:52, :62: no link until bucket-requirements); `skip_access_check` (:62); `AbortIncompleteMultipartUpload` (:63); Object Lock (:63); `gcs_hmac`, `gcp_oauth`, `test_gcs_live` (:52); `SYSTEM CAS` (:61); generation 4 (:110); `cas-migrate-pool` (:110); `Packed` parts (:110); "pool prefix" per shard (:72).

`quick-start.md`
- "conditional writes" (:22); server UUID file (:59); `NO_ELEMENTS_IN_CONFIG` code 139 (:67); `state_detail`, `Follower`, `NotLeader`, `TooFewChanges` (:88-147); "leader" (:147); "mounted" pool members (:165); precommit, blobs, promote, refs, manifest (:161); "relink"/fetch (:163); "blob-intent object keys" (:189); `cas-migrate-pool` (:189).

`configuration.md`
- "attempt envelope", "write reserve" (:114-125, defined only by formula); fence, fenced (:114); lease TTL (:114); "token state" and "dialect" (:127, :500); generation-token (GCS) disk (:113); namespace, a different meaning (:66); `Packed` (:112); "reducer shards" (:117); fold, `pending` row, `standing`, candidate, condemned (:123, :338-340); "hot ref", catalog (:170-171); janitor (:123); manifest sweep (:332); seal (:116); reader generation (:585); `CLOCK_BOOTTIME` (:131); tombstone (:127); "scratch" vs "staging" (:107, :128).

`operations/health.md`
- slot (:67 "A read-only mount has no slot"); mount (:67); fence, `Fenced` (:84); tombstone (:214); ref table, ref-log (:209); precommit (:213); condemned, referenced (:137); fold (:153); deletion intent (:153); `REBUILD` (:144); envelope, `write_reserve_ms` (:56); `writer_epoch` (:267); `HolderObservedDead` (:267); "statistics generation" (:80); namespace (:285).

`operations/troubleshooting.md`
- lane, wedged lane (:25); `isDefinitelyRefusedWrite`, "request engine" (:24); compare-and-swap (:22); ref-log txn, successor's tombstone, incarnation (:25); `cas-fsck` (:32: first mention in this page, no link at that row); `blobs_awaiting_fold` (:32); intent classes (:34-35); legacy markers (:42); remount generation, BOOTTIME (:19); relink (:30); `Removing` namespace, cleanup evidence, terminal record (:46); generation 4 (:52).

A glossary page would fix most of these in one place.

## 5. "Is this true today?"

Places where I could not tell present from past, or a dev-time detail from a product fact:

| Where | Quote | What I wanted instead |
|---|---|---|
| `index.md:52` and `bucket-requirements.md:251-254` | "the regular `gcs_hmac` live tests passed on an earlier build" / "in September 2026, on an earlier build" | One line of support status: "GCS: not supported yet." Test history is not product behaviour. |
| `index.md:104-110` | "Starting with release 26.8 ... A pool written by a release before 26.8 needs the documented migration" | A first line saying "If you start fresh on 26.8, ignore this." |
| `configuration.md:101-102` | "any setting below may change ... or disappear entirely before release" | 26.6 was released. Say "may change in a later release". |
| `quick-start.md:56` | "The code enforces the 255-byte maximum without stating a reason." | State the limit; leave out the code and the reason. |
| `quick-start.md:189` | "`cas-migrate-pool` checks it again." | Again after what? I have never run it. |
| `configuration.md:66` and `:504-507` | "the temporary unprefixed aliases" / "will stop being accepted" | I have no old config. Is it a feature today? |
| `configuration.md:260` | "not supported in the current MVP" | Replace "MVP" with the fact. |
| `configuration.md:486-488` | "This build requires generation 4 ... Builds that support generation 4 can share the pool during the sweep schedule rollout" | Which build? Which rollout? |
| `configuration.md:492` | "Two settings are retired. They stay declared so existing configurations still load" | Retired when? I never had them. |
| `configuration.md:528-538` | "`cas_mount_lease_ttl_ms` moves from `30000` to `40000`" / "from a fixed 90 s" / "caps move from `5000` to `0`" | State the default. If 26.6 differs, give one line in the 26.6 upgrade page. |
| `configuration.md:542-544` | "before `v26.6.8.20003`; in the 26.8 line, before the merge of https://github.com/Altinity/ClickHouse/pull/2805" | I have no "26.8 line" build. Remove the PR; say "26.6 servers". |
| `migration.md:168-172` | "The new default lease is 40 s. A server built before the declared-lease rule ..." | "New" since when? Same issue as above. |
| `migration.md:204-208` | "Earlier builds counted one seal per closed epoch" / "Removed" / "New: tombstones written by..." | A changelog inside a how-to. Show the current names only. |
| `migration.md:213` | "26.8 builds without deletion intents have ceiling 2 or 3" | A build that I cannot install. |
| `migration.md:674`, `:713-715` | "retired by 26.6.4", "A 26.6.4 decommission that stopped midway" | Is 26.6.4 different from the 26.6 release I run? |
| `bucket-layout.md:63-77` | "Temporary files of older builds" | Mark it as 26.6 only, and put it into the upgrade page. |
| `troubleshooting.md:42` | "`legacy_markers` is nonzero on a generation 4 pool ... `.meta` marker objects left from an older generation" | Only after an upgrade. Say that. |
| `architecture/mounts-and-leases.md:10` | "Page 4 of 4 in the CAS architecture set" | Stale: there are 13 architecture pages. |
| `roadmap.md:13-14` | "a project this deep in adversarial verification collects real dead ends" | Tone and jargon; say what is planned. |
| `backup.md:15-16` and `roadmap.md:102` | "designed but not implemented" / "approved but not implemented" | Future plans on a how-to page. Move to the roadmap. |

Internal contradictions that add to the doubt:

- `index.md:16` ("keeps no state in `Keeper`") vs `index.md:47`.
- `migration.md:178` ("Upgrade the servers one at a time") vs `configuration.md:587` ("no mixed-version operation") vs `configuration.md:488`.
- `health.md:2` ("three most common bad states") vs four bad states.
- `{replica}` as the recommended id (`configuration.md:32`) vs "Use a literal" (`quick-start.md:56`).
- Restart wait: "about 43 s to 47 s" (`configuration.md:209`, :531) vs "about 50 s" (`health.md:268`, `tuning.md:96`).

## 6. Where I gave up, and what helped

### Ten places I gave up or skipped

| # | Page, heading | Words | Why |
|---|---|---|---|
| 1 | `bucket-requirements.md` "Request rate, and the limit that is not the one you expect" (:186-247) | ~800 | About Google Cloud Storage; I use AWS. I read the first 100 words to find that out. |
| 2 | `bucket-requirements.md` batch-delete probe paragraphs (:36-85) | ~700 | Error names and probe steps. No action for me. |
| 3 | `configuration.md` `cas_gc_io_concurrency`, `cas_request_window_ms` rows (:123-125) | ~750 | Table cells of 330 and 420 words. |
| 4 | `configuration.md` "Blob-delete request size" (:352-436) | ~1,300 | Trial rounds, ceilings, holds. Tuning of an algorithm I did not know existed. |
| 5 | `configuration.md` "Orphan-manifest sweep schedule" (:438-481) | ~600 | Timestamps and cursors. |
| 6 | `configuration.md` "Updates that keep losing races" (:167-188) | ~350 | Arithmetic on pauses. |
| 7 | `troubleshooting.md` rows 19-24, 43-46 (:19-24, :43-46) | ~1,500 | Cells of 150 to 300 words; I read the symptom column and jumped to the action. |
| 8 | `migration.md` system table column lists (:453-578) | ~1,700 | A reference for tables, on a page called migration. |
| 9 | `health.md` "Restart wait after a hard kill" formula (:296-327) | ~500 | `L + L / 20 + P / 2`. I read "wait, about 50 seconds" and stopped. |
| 10 | `architecture/garbage-collection.md` (18,000 words) | all | Opened it for the definition of "fold"; closed it after one screen. |

### Five most helpful places (keep them in a rework)

1. `index.md:24-40` the storage-room table and "So space comes back some time after `DROP`, not at once."
2. `quick-start.md:73-147` each step with expected output, and the lists of acceptable variants (:144-147).
3. `index.md:44-65` "What it solves and what it does not" and "When not to use it": a yes / partly / no table with reasons.
4. `health.md:32-56` each check as SQL, "healthy when" bullets, and the Prometheus name; also the three-term list at :16-20.
5. `bucket-layout.md:26-40` the tree of the pool and `:135-149` "Who deletes what, and when" with the three reasons that space does not return. Also the symptom-first table in `troubleshooting.md:17`.

## 7. The ten changes that would have helped me most

1. **Add an end-to-end page: two servers, one S3 bucket, `ReplicatedMergeTree`.** Both configs side by side with "same" and "different" marked, the table DDL, a check query that proves the second server shares blobs. (Tasks b, c.)
2. **Add an AWS S3 checklist with a copy-paste IAM policy and lifecycle rule.** Move GCS, probe internals and request-rate math to a separate "other stores" page. (Task a.)
3. **Add a glossary page and link each term at first use.** Pool, blob, manifest, ref, namespace, server root, mount, lease, GC leader, fold, precommit, deletion intent, fence. One or two sentences each, in user words. (Tasks m, glossary.)
4. **Write one "Upgrade from 26.6 to 26.8" page with one path.** Numbered steps, total downtime, what you cannot undo. Remove "one at a time" vs "stop everything" and the pull request 2805 text. (Task i.)
5. **Remove history from user pages.** No PR numbers, "earlier build", "moves from X to Y", "retired", "temporary", test dates. Keep 26.6 facts only on the upgrade page. (Section 5.)
6. **Split the "Migration" page.** "Move data onto CAS" with a plain-S3 example and a note on cost and replicated tables; "Remove a server"; and move the system table columns to the reference pages. (Task h.)
7. **Make one recommended configuration and use it everywhere.** Decide: cache disk or not, `{replica}` or literal, all-CAS policy or cold tier. Say plainly if a demo shape is a demo shape. (Tasks b, c.)
8. **Give settings a short "you may change" list and a "never change" list.** Keep table cells under two sentences; put long mechanics in sub-sections that the table links to. (Task j.)
9. **Add a cost page.** Requests per INSERT, per merge, per lease renewal, per GC round, against a plain S3 disk, and how to read your own numbers from `cas_requests_total` or the provider report. (Task l.)
10. **Rewrite the incident pages as recipes.** Health page: fix "three vs four bad states", add one daily query set, enable `cas_log` tables in the quick start. Failed INSERT: one decision flow ending in "safe to retry with this setting / not safe, do X". Dead server: one flow with the wait and the command. (Tasks d, f, k.)
