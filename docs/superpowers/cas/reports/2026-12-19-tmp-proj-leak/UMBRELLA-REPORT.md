# Review report: b2454e80ad52..b0ca86833774 (fix/antalya-26.8/cas-tmp-projection-leftovers)

## Summary
The product change (discard of staged `.tmp_proj` entries in `ContentAddressedTransaction::removeRecursive` plus the explicit call in
`MergeProjectionPartsTask`) holds for every producer the premise audit found. No blocker in product code. The open work is in the
docs section, the two stateless tests and comments. Readers: 1, 2, 3, 7, 11, 12, 13, 16 (sonnet), 17 (opus); second external review
(`../CODE-REVIEW-astra2.md`) folded in. Code reading only.

## Reviewed scope
- Diff: `../final.diff`, 9 files, +470. Base `b2454e80ad52`.
- Moving parts: CAS transaction (`removeRecursive`, `eraseStagedEntriesUnder`); `MergeProjectionPartsTask.cpp` (+6);
  gtest suite `CASTransactionNestedRemove`; tests 06184, 06185; docs section in `troubleshooting.md`.

## Major issues
1. Docs recipe is unnecessary and leads back into the detach loop. Risk 62. Sources: 1, 17, astra2 (5, 6), 12, 3.
   - `ALTER TABLE t ATTACH PART '<name>' FROM '<prefixed directory>'` exists in the base (`MergeTreeData::tryLoadPartsToAttach`,
     `command.from_path`); the offline rename with `clickhouse disks` is not needed. To verify by a run on a CAS disk.
   - The re-attached part still has the leftovers in its manifest; the section has no "run `OPTIMIZE ... FINAL` on a fixed server
     before `CHECK TABLE`" step. Whether a merge / mutation on a fixed server drops leftovers that are in the committed base is
     unverified (author claim 10): to verify by a run.
   - "A `covered-by-broken_` part and the `broken_` part that covers it hold the same rows" is false in general
     (`StorageReplicatedMergeTree.cpp` clones every part in the range).
   - Hard-coded "40 s", realistic-looking UUID path, tangent paragraphs.
2. Stateless tests: destructive and weak spots. Risk 55. Sources: astra2 (1, 8, 9), 11, 7, 16.
   - `rm -rf "${CLICKHOUSE_DISKS_FILES:?}/${CLICKHOUSE_DATABASE:?}_"*_pool` at the start: with a shared database name it deletes
     other runs' pools; with the harness's random database it removes nothing. Remove it.
   - No cleanup of the pools at the end; no `zookeeper` tag on 06184 (it uses `ReplicatedMergeTree`); no `long` tag (12M rows in
     06185, six 2.4M-row tables in 06184).
   - `final_projection_entries` is satisfied by insert-time manifests; it does not prove the rebuilt manifest was read.
   - Row counts leave about 13% margin over the rebuild block size.
   - Header of 06185 lists "a plain merge"; no such case.

## Minor issues / improvements
3. Call-site comment gives a partial reason ("the part destructor cannot report a failure"); the main reason: destructor removal
   goes through the disk in a separate transaction that has none of the parent's staging. Sources: 2, 17, astra2.
4. Suffix test is wider than temporary projection directories (`p.proj/other.tmp_proj` matches). Restrict to a single path
   component. Sources: astra2 (7), 7.
5. `kTemporaryProjectionSuffix` is one more spelling of `".tmp_proj"` (others in MergeTree code). Sources: 1, 2, 7, 16.
6. The early return before the admission gate is not recorded in the operation contract
   (`ContentAddressedMetadataStorage.h`, operation inventory). Sources: astra2 (4).
7. gtests that do not reach the new branch: `KeepsCommittedBaseEntries` removes `p.proj`; `NoOpOnFinishedTransaction`,
   `OtherTransactionDoesNotSeeStaging` pin older behaviour. The suite header still says "a nested directory". Sources: 11, 3, 16.
8. Long comment in `removeRecursive`: four sentences, one constraint. Sources: 16, 3, 7.

## Rejected findings
- "The new branch runs after `checkOpAdmitted`" (reader 12): false, it is before the gate; gtest `WorksWhileAdmissionRefuses`.
- Merge 06184 and 06185 into one file (reader 16): tests stay self-contained.
- Move the docs section to another pull request (reader 3): the owner asked for it in this one.

## Accepted as unreachable (kept, to be stated in the design and the PR text)
- Empty manifest when a transaction staged only `.tmp_proj` files and discards them (astra2 2).
- A discarded write keeps `has_finalized_file_write` and can let publication drop a nested-only base (astra2 3).
Both need a transaction that MergeTree does not build: every rebuild stages the merged output before the discard.

## Needs verification
- `ATTACH PART ... FROM` on a CAS disk (run).
- A part whose committed manifest has leftovers: effect of `OPTIMIZE ... FINAL`, a mutation and `MATERIALIZE PROJECTION` on a fixed
  server (run).
- No writer registers files of the parent part on another thread while `eraseStagedEntriesUnder` runs (readers 13, 17 traced
  `MergeTask` / `MutateTask` ordering and found none).

## Premises and claim coverage
- Invariant: a published manifest of a part holds no entry under a `*.tmp_proj` directory staged by the publishing transaction.
- Producers covered: level-0 temporary parts of `MergeTask` and `MutateTask`, every merge level, a part forwarded alone, the last
  part renamed to `.proj`, cancelled or failed rebuilds (transaction dropped). `text_index_tmp` uses its own transaction.
- Claim 10 (old leftovers are cleaned by a later merge): not verified.
- Commit messages 78929547bd2d and b56c387c1b11 describe an earlier state; the PR text must describe the final one.

## Final verdict
Status: request changes (docs and tests; product code approved)
Minimum required actions:
- Rewrite the docs section around `ATTACH PART ... FROM` after the two verification runs.
- Remove the wildcard `rm -rf`; add tags and cleanup; scope the positive control.
- Fix the call-site comment; restrict the suffix test to one path component; record the admission exception.
