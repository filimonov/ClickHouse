# CAS Documentation Rework Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Rebuild the CAS user documentation around the target table of contents of the spec, in one pull request to `antalya-26.8` whose commits follow four stages, with no true fact lost and every fact checked against the code.

**Architecture:** A fact ledger per source page drives every move: each statement gets one disposition and, if kept, a confirming code reference. Small check scripts (links and anchors, front matter, ledger completeness, retired terms) gate every commit, and two independent reviewers check every commit. Procedures are run on a local stand before they are written down.

**Tech Stack:** Markdown docs under `docs/en` (Mintlify site, navigation from front matter), Python 3 check scripts, `promtool` in Docker for the alert rule tests, a Docker Compose stand with RustFS, release image `altinity/clickhouse-server:26.6.8.20004.altinityantalya`.

**Spec:** `docs/superpowers/specs/2026-12-19-cas-docs-rework-design.md`. Audits: `docs/superpowers/cas/reports/2026-12-19-docs-audit/EXPERT-REVIEW.md`, `NOVICE-REVIEW.md`.

## Global Constraints

- One pull request to `antalya-26.8`; commits in stage order 1, 2, 3, 4; within a stage one commit per page or page group.
- Two places of work. Docs change in a new worktree `/home/mfilimonov/workspace/ClickHouse/cas-docs`, branch `docs/antalya-26.8/cas-docs-rework`. Ledger, check reports, tools and stand scripts live in the `master` worktree on branch `cas-gc-rebuild` under `docs/superpowers/cas/reports/2026-12-19-docs-audit/` (called `AUDIT/` below) and are never part of the pull request.
- Base: a tree with pull requests 3144, 3166 and 3167. If they are not merged, start from a merge of their heads; the pull request stays a draft.
- No change to server code, settings, messages or system tables. A code behaviour that looks wrong goes to `AUDIT/CODE-FINDINGS.md` and the page stops at a note.
- Scope of files: `docs/en/antalya/cas/**`, `docs/en/operations/system-tables/cas_*.md`, the CAS parts of `docs/concepts/features/tools-and-utilities/clickhouse-disks.mdx`, `utils/cas-monitoring/README.md`, and references into the docs from `utils/cas-monitoring/alerts/**` and `utils/cas-monitoring/dashboards/**`.
- Every heading has `{#anchor}`; every new file has front matter `description`, `sidebar_label`, `sidebar_position`, `slug`, `title`, `doc_type`.
- A page that existed at tag `v26.6.8.20004-1.altinityantalya` and survives keeps its file path and `slug`.
- Six dispositions only: keep; move to its home; move to "For developers"; shorten to a 26.6 note; delete as history; delete as duplicate.
- `CAS` means the product only; compare-and-swap is "conditional write".
- Product position: the main use is a second, cold tier; primary storage and dynamic scaling are experimental; a cluster with many shards uses one pool per shard (`{shard}` in the pool prefix).
- Supported stores as stated today; checklist and IAM policy for AWS S3; GCS keeps "implemented, release gate pending"; a pool on local object storage is for tests and development.
- Prose: plain engineering English, sentences of at most about 25 words, paragraphs of at most 4 sentences, names in backticks, functions without parentheses, no private references, no history wording.
- Commit trailers, typed by hand, no `-s`: `Signed-off-by: Mikhail Filimonov <mfilimonov@altinity.com>` then `Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>`. Commit exact paths with `git commit -F <file> -- <paths>`. No push without the owner's word.
- Stand rules: own Compose project prefix `casdocs`; never ports 9010, 9181, 11121, 18123, 18124, 18474, 19000, 19681-19684, 21200-21213, 27351-27357, 3000; touch only own containers; stop processes by exact PID.

## Review Focus

1. An anchor cited by an alert rule annotation, a `promtool` fixture or a dashboard description moves: the alert text must still lead to a real section. Pinned by `docs_check.py` (Task 1) run in every page task.
2. A source page is split over three targets (`migration.md`, `debugging.md`): a fact falls between them. Pinned by `ledger_check.py --require-complete` on that source page (Tasks 12, 14, 15, 18, 19).
3. An open pull request changes a source page after its ledger was taken. Pinned by the source hash column of the ledger and `ledger_check.py --source-rev` (Task 1, run at the start of every page task).
4. A reader copies a whole configuration block and the server does not start (an undefined macro, a path that does not exist). Pinned by running every configuration block of a task page on the stand (Tasks 6, 7, 9, 10, 12).
5. A 26.6 URL stops resolving. Pinned by `docs_check.py --slugs-from-tag v26.6.8.20004-1.altinityantalya` (Task 1, final run in Task 26).

---

## File Structure

Target files in the docs worktree (`K` = kept path from 26.6, `N` = new, `R` = renamed from a 26.8-only file):

| Target page | File | |
|---|---|---|
| Overview | `docs/en/antalya/cas/index.md` | K |
| Quick start | `docs/en/antalya/cas/quick-start.md` | K |
| How CAS works (with glossary) | `docs/en/antalya/cas/how-it-works.md` | N |
| Bucket requirements | `docs/en/antalya/cas/bucket-requirements.md` | K |
| Two servers, one bucket | `docs/en/antalya/cas/two-servers.md` | N |
| Plan a deployment | `docs/en/antalya/cas/planning.md` | R from `tuning.md` |
| Daily health | `docs/en/antalya/cas/operations/health.md` | K (26.8 file) |
| Monitoring and alerts | `docs/en/antalya/cas/operations/monitoring.md` | K |
| Backup and restore | `docs/en/antalya/cas/operations/backup.md` | K |
| Capacity and cost | `docs/en/antalya/cas/operations/capacity-and-cost.md` | N |
| Upgrade from 26.6 | `docs/en/antalya/cas/operations/upgrade-from-26-6.md` | N |
| Move data to and from CAS | `docs/en/antalya/cas/operations/migration.md` | K |
| Add and remove servers | `docs/en/antalya/cas/operations/servers.md` | N |
| Troubleshooting | `docs/en/antalya/cas/operations/troubleshooting.md` | K |
| Investigation | `docs/en/antalya/cas/operations/debugging.md` | K |
| Settings | `docs/en/antalya/cas/configuration.md` | K |
| `SYSTEM CAS` statements | `docs/en/antalya/cas/reference/system-statements.md` | N |
| Offline tools | `docs/en/antalya/cas/reference/tools.md` | N |
| Metrics and events | `docs/en/antalya/cas/reference/metrics-and-events.md` | N |
| Error messages | `docs/en/antalya/cas/reference/error-messages.md` | N |
| Bucket layout | `docs/en/antalya/cas/bucket-layout.md` | K (26.8 file) |
| Status and limits | `docs/en/antalya/cas/roadmap.md` | K |
| System tables | `docs/en/operations/system-tables/cas_*.md` | K |
| For developers | `docs/en/antalya/cas/architecture/*.md` (13 pages) | K |

Files in `AUDIT/` (master worktree):

| File | Responsibility |
|---|---|
| `tools/docs_check.py` | Links, anchors, front matter, slugs against the 26.6 tag, references from the monitoring kit |
| `tools/ledger_check.py` | Ledger format, completeness, source revision, code reference present |
| `tools/terms_check.py` | Retired terms outside the glossary |
| `tools/test_tools.py` | Tests of the three scripts on fixtures in `tools/fixtures/` |
| `BASE.md` | The starting commit of the docs branch and how it was built |
| `TERMS.md` | One chosen name per concept, retired names |
| `PAGEMAP.md` | Every source section and its target page |
| `ledger/<source-page>.tsv` | One row per fact |
| `checks/<nn>-<short-name>.correctness.md`, `.quality.md` | The two reviews of each commit |
| `stand/` | Compose file, configs and scripts of the procedure stand; `stand/runs/<task>/` transcripts |
| `CODE-FINDINGS.md` | Code behaviour that looks wrong, for the owner |

Ledger row format (tab-separated, header line required):

```
id	source_rev	source_page	source_line	fact	disposition	target_page	target_anchor	code_ref	note
```

`disposition` is one of `keep`, `move-home`, `move-dev`, `note-26.6`, `delete-history`, `delete-duplicate`. `target_page` and `target_anchor` are required unless `delete-history`. `code_ref` (`path:line` at the base commit) is required for `keep`, `move-home`, `move-dev`, `note-26.6`. For `delete-duplicate`, `target_page` and `target_anchor` name the home that holds the fact.

## The page task procedure

Tasks 4 to 25 each follow these steps. A task lists only what is specific to it.

- [ ] **P1: Ledger.** Run `ledger_check.py --source-rev` for the task's source pages; rebuild rows of any page whose source changed. Add one row per factual statement of the source text in scope, with `fact` in at most 15 words. Use appendix A of `EXPERT-REVIEW.md` as the starting list of history passages, not as the answer: decide each row yourself.
- [ ] **P2: Dispositions.** Fill `disposition`. A difference from 26.6 that a user can meet is `note-26.6`, never `delete-history`.
- [ ] **P3: Code check.** For every row that is not deleted, find the confirming code at the base commit and fill `code_ref`. A statement that the code does not confirm is reworded to what the code shows; a behaviour that looks wrong goes to `CODE-FINDINGS.md` and the task stops at a note.
- [ ] **P4: Stand.** Run the procedures and configuration blocks the task names on the stand; save the transcript to `AUDIT/stand/runs/<task>/`. The docs show the commands that ran and their real output.
- [ ] **P5: Write.** Write the target page. Move `move-dev` text to the developer page named in the task, at a heading that fits. Replace every other copy of a fact by a link to its home. Fill `target_page` and `target_anchor`.
- [ ] **P6: References.** Update every reference to a moved anchor in `utils/cas-monitoring/alerts/**` (rules and test fixtures), `utils/cas-monitoring/dashboards/**` and `utils/cas-monitoring/README.md`.
- [ ] **P7: Checks.** Run, from the docs worktree:
  - `python3 $AUDIT/tools/docs_check.py --root . --kit utils/cas-monitoring` → `OK 0 problems`
  - `python3 $AUDIT/tools/ledger_check.py --require-complete <source pages of the task>` → `OK`
  - `python3 $AUDIT/tools/terms_check.py --root . --terms $AUDIT/TERMS.md <target pages of the task>` → `OK`
  - `promtool test rules` for the three rule test files (Docker command in `utils/cas-monitoring/README.md`) → `SUCCESS` three times.
- [ ] **P8: Commit** the docs paths in the docs worktree, and the ledger and transcripts in the master worktree, each with exact paths.
- [ ] **P9: Two reviews.** Dispatch two fresh reviewers who did not write the commit: one for correctness, one for quality, each with the commit hash, the ledger files, the spec section "Two checks after every commit" and nothing from the author. Each writes its file under `AUDIT/checks/` with a first line `PASS` or `FAIL`. On `FAIL`, fix in a new commit and repeat P7 to P9 for that commit.

---

### Task 1: Check tools

**Files:**
- Create: `AUDIT/tools/docs_check.py`, `AUDIT/tools/ledger_check.py`, `AUDIT/tools/terms_check.py`, `AUDIT/tools/test_tools.py`, `AUDIT/tools/fixtures/**`

**Interfaces:**
- Produces: the three commands of step P7 with these exit rules: exit 0 and a last line starting `OK`; else exit 1 and one line per problem `path:line: message`.

- [ ] **Step 1: Write the failing tests** in `test_tools.py` (pytest), each on a small fixture tree:

```python
def test_docs_check_reports_broken_anchor():        # link to /antalya/cas/x#missing -> 1 problem naming the anchor
def test_docs_check_reports_heading_without_anchor():
def test_docs_check_reports_missing_front_matter_field():   # each of the six fields
def test_docs_check_reports_kit_reference_to_missing_anchor():  # a rule annotation that cites docs/...#gone
def test_docs_check_slugs_from_tag_reports_lost_slug():     # a slug list file stands in for the tag
def test_docs_check_passes_clean_tree():
def test_ledger_check_rejects_unknown_disposition():
def test_ledger_check_require_complete_rejects_empty_disposition():
def test_ledger_check_requires_code_ref_for_kept_rows():
def test_ledger_check_requires_home_for_delete_duplicate():
def test_ledger_check_source_rev_reports_changed_page():   # page content hash differs from the recorded revision
def test_terms_check_reports_retired_term_outside_glossary():
def test_terms_check_allows_retired_term_in_also_called_note():
```

- [ ] **Step 2: Run** `python3 -m pytest AUDIT/tools/test_tools.py -q` → all fail with import errors.
- [ ] **Step 3: Implement** the three scripts. `docs_check.py` resolves a link by the `slug` of front matter and by relative path; anchors come from `{#...}` in headings; external links are not fetched. `--slugs-from-tag TAG` reads the slugs with `git show TAG:<path>`. `ledger_check.py --source-rev` compares `git hash-object` of each source page at the recorded `source_rev` with the page at `BASE.md`'s commit.
- [ ] **Step 4: Run** the tests → all pass.
- [ ] **Step 5: Commit** in the master worktree.

### Task 2: Workspace, base tree, page map and terms

**Files:**
- Create: worktree `cas-docs`; `AUDIT/BASE.md`, `AUDIT/PAGEMAP.md`, `AUDIT/TERMS.md`

**Interfaces:**
- Produces: the base commit recorded in `BASE.md`; `PAGEMAP.md` rows `source_page | source_heading | target_file | target_heading`; `TERMS.md` rows `concept | chosen name | retired names | where defined`.

- [ ] **Step 1:** Create the worktree from `antalya-26.8` with `create_subtree_branch.sh` (see memory note on new worktrees). If 3144, 3166 or 3167 is not merged, merge their heads into the new branch (resolve `debugging.md` and `monitoring.md` by taking the 3166 side and re-applying the 3167 sentences) and record every merged commit in `BASE.md`.
- [ ] **Step 2:** Run `docs_check.py --root . --kit utils/cas-monitoring` on the base and save the output to `AUDIT/BASE-PROBLEMS.txt`: the list Stage 1 must clear.
- [ ] **Step 3:** Write `PAGEMAP.md`: every heading of every source page mapped to a target file of the File Structure table. A heading that splits gets one row per part.
- [ ] **Step 4:** Write `TERMS.md` from section 6.5 of `EXPERT-REVIEW.md` and section 4 of `NOVICE-REVIEW.md`: one chosen name per concept, taken from the name the code and the system tables show to a user. Fixed: `CAS` (product only), "conditional write".
- [ ] **Step 5:** Commit in the master worktree. Dispatch one reviewer to check `PAGEMAP.md` for a source heading with no target and `TERMS.md` for a concept with two chosen names; fix; verdict to `AUDIT/checks/00-pagemap-terms.md`.

### Task 3: Procedure stand

**Files:**
- Create: `AUDIT/stand/compose.yml`, `AUDIT/stand/configs/**`, `AUDIT/stand/up.sh`, `AUDIT/stand/down.sh`, `AUDIT/stand/README.md`

**Interfaces:**
- Produces: `up.sh <scenario>` for scenarios `one-local`, `two-s3`, `upgrade-266`; each prints the HTTP ports of the servers and exits 0 when `SELECT 1` answers on each. `down.sh` removes only containers and volumes of project `casdocs`.

- [ ] **Step 1:** Build the server binary of the base commit (release build, `ENABLE_RUST=OFF`, under the shared ninja lock, log in the build directory) or reuse a pinned binary of the same commit; record `GIT_HASH` from `system.build_options` in `README.md`.
- [ ] **Step 2:** Write the Compose file: RustFS, Keeper, two ClickHouse servers; for `upgrade-266` the 26.6 image writes the pool first. Reuse the harness of `tmp/rebuild266/scripts` for the 26.6 side.
- [ ] **Step 3:** Run `up.sh two-s3`, create a `ReplicatedMergeTree` table on a policy with a hot local tier and a CAS cold tier, insert, move a partition to the cold tier, select on both servers; then `down.sh`. Expected: equal counts on both servers; `docker ps` shows no `casdocs` container afterwards.
- [ ] **Step 4:** Commit in the master worktree.

## Stage 1: deletions and mechanics

### Task 4: Delete history no release had

Sources: all pages. Scope of this task: only rows whose disposition is `delete-history`; every other row is left for its page task.

- Candidate list: appendix A of `EXPERT-REVIEW.md` (about 270 passages; the 45 to 60 marked as states no user ran), section 5 of `NOVICE-REVIEW.md`.
- Specific checks: after the commit `grep -rnE "pull request [0-9]+|/pull/[0-9]+|earlier build|reader generation 3" docs/en/antalya/cas docs/en/operations/system-tables/cas_*.md` prints nothing outside `operations/migration.md`.
- Commits: one per page group (user pages; system tables; developer pages), no new sentences except the minimal rewording that keeps a paragraph grammatical.

### Task 5: Mechanical fixes and the upgrade-order contradiction

- Clear every line of `AUDIT/BASE-PROBLEMS.txt`.
- Fix the items of step 1 of the expert's work plan (section 9 of `EXPERT-REVIEW.md`): broken anchor `troubleshooting.md:208`, GC phase anchors that carry old numbers, wrong counts ("three bad states", "three system tables"), "26.8" mislabels of 26.6 objects in `migration.md`.
- Contradiction `migration.md:178` ("one at a time") against `configuration.md:587` ("no mixed-version operation"): read the pool format check at mount and the migration tool in the code, run `up.sh upgrade-266` with one upgraded and one old server, and state on both pages what happened. If the outcome is unsafe, stop and write `CODE-FINDINGS.md`.

## Stage 2: skeleton

### Task 6: Section layout and the "For developers" marking

- Set `sidebar_position` and `sidebar_label` so that the sidebar order is Start, Set up, Operate, Reference, For developers; find how the site groups pages (front matter or `docs/docs.json`) and follow it.
- Rename `tuning.md` to `planning.md` with `git mv`; fix inbound links.
- Create the four `reference/*.md` files and `operations/upgrade-from-26-6.md`, `operations/servers.md`. No page may be an empty placeholder: move one already-clean section into each new file (for example the statement list of `configuration.md` into `reference/system-statements.md`), with its ledger rows. Each new file is listed in `PAGEMAP.md`.
- Every `architecture/*.md` page gets, right after the title, the line: `This page is for developers of CAS. To run CAS you do not need it; start at [How CAS works](/antalya/cas/how-it-works).`
- Test: `docs_check.py` passes; a reader reaches every page from `index.md` in at most two links (add `--max-depth 2 --from docs/en/antalya/cas/index.md` to `docs_check.py` with a test in `test_tools.py` first).

### Task 7: How CAS works, with the glossary

- Target: `how-it-works.md`, about 3000 words. Sources: `index.md:22-40`, `architecture/index.md`, the crash table of `architecture/part-lifecycle.md`, lease and GC summaries.
- Must hold: blob, manifest, pool, pool member, mount lease, GC round, in plain words; what happens on insert, merge, drop and restart; when space returns; the role of Keeper stated without the misreading the novice hit (`index.md:16`); the glossary with every row of `TERMS.md`, each linked to its depth page.
- Pictures: at most four diagrams in the format the docs site already renders (check one existing diagram in `docs/en` and validate the built output, not only the source).
- Stand: none. Code check: every sentence that says what the server does.

### Task 8: Two servers, one bucket

- Target: `two-servers.md`. Stand scenario `two-s3`.
- Must hold: whole configuration files for both servers with the values that differ marked; a storage policy with a hot local tier and a CAS cold tier; the pool prefix with `{shard}`; `ReplicatedMergeTree` DDL; a TTL move to the cold tier; a verification query with its expected output on both servers; what to check if the second server does not start.
- Every block is copied from `AUDIT/stand/runs/task8/` after it ran.

### Task 9: Capacity and cost

- Target: `operations/capacity-and-cost.md`. Sources: `bucket-layout.md:114-133`, `bucket-requirements.md:186-247`, `architecture/garbage-collection.md` cost tables (which stay in the developer part; this page links to them).
- Must hold: objects per part by part type; bucket size against table size and when they differ; requests per insert, per merge, per GC round and per idle hour, each measured on the stand from `cas_requests_total` and stated with the workload that produced it; the SQL to read the same numbers on a live server. No prices.

## Stage 3: user sections

### Task 10: Overview and quick start

- Targets: `index.md`, `quick-start.md`. The overview states the product position of the spec in its first screen and maps the pages. The quick start stays a one-server local demo and says so, then points to Task 8's page for a real deployment. Stand scenario `one-local`; every block runs.

### Task 11: Bucket requirements and plan a deployment

- Targets: `bucket-requirements.md`, `planning.md`. Bucket page: checklist first, then a complete IAM policy for AWS S3 (run on the stand's store for the rights it can check; the AWS policy is derived from the requests the code sends and each action is tied to a `code_ref`), supported stores as stated today, what must not run on the bucket. Probe internals and GCS request details: `move-dev` to `architecture/backend.md`.
- Planning page: cold tier as the recommended layout, one pool per shard and the reason, server ids, caches, the few settings to decide, the experimental layouts marked as such.

### Task 12: Upgrade from 26.6, move data, add and remove servers

- Source: `operations/migration.md` (split three ways), `configuration.md:483-599`, `debugging.md:904-921`, `troubleshooting.md:41-52`, operator parts of `architecture/mounts-and-leases.md`.
- Targets: `operations/upgrade-from-26-6.md` (one ordered runbook with points of no return and one 26.6 to 26.8 name table), `operations/migration.md` (moving data both ways, with rollback), `operations/servers.md` (ids, removing a member, a server that never returns; `SYSTEM CAS DROP POOL MEMBER` with its preconditions and what it deletes).
- Stand: `upgrade-266` end to end; a move from a plain S3 disk to CAS and back; removal of one server. Three commits, one per target.

### Task 13: Daily health, monitoring and alerts, kit README

- Targets: `operations/health.md` (one table: check, SQL, metric, alert rule, healthy value; then the bad states), `operations/monitoring.md` (the kit, every alert rule with meaning and action), `utils/cas-monitoring/README.md` (install steps and file list; panel and rule notes link to the docs).
- Metric tables: `move-home` to Task 17's page. Pool statistics internals: `move-dev` to `architecture/garbage-collection.md`.
- P6 is the main risk here: rule annotations and their fixtures.

### Task 14: Backup and restore

- Target: `operations/backup.md`; add the operations content the expert lists as thin; stand: `BACKUP` and `RESTORE` of a replicated table on `two-s3`.

### Task 15: Troubleshooting and error messages

- Targets: `operations/troubleshooting.md` (symptom index by area: writes, reads, GC, members, store, startup; one-line cells that link to procedures), `reference/error-messages.md` (message text, code, meaning, link). Message texts are copied from the code with `code_ref`. Commit and cancellation semantics: `move-dev`.

### Task 16: Investigation, statements and tools

- Source: `operations/debugging.md` split three ways.
- Targets: `operations/debugging.md` (SQL recipes, what to collect for a bug report), `reference/system-statements.md` (each `SYSTEM CAS` statement: syntax, privileges, effect, output columns, errors; every statement run on the stand), `reference/tools.md` (`clickhouse-disks` CAS commands, flags, output, exit codes; `clickhouse-disks.mdx` links here instead of repeating). Three commits.

### Task 17: Settings, metrics and events

- Targets: `configuration.md` (grouped tables: setting, type, default, range, reload or restart, one-line meaning, link), `reference/metrics-and-events.md` (every metric and event once: name, type, unit, Prometheus name, meaning).
- Every default, range and name comes from the code with `code_ref`; a test in the task: a script lists the CAS settings and events from the code and the page tables and reports any name on one side only (add it as `AUDIT/tools/names_check.py` with a test first).
- Algorithms in cells: `move-dev` to `architecture/garbage-collection.md` or the page that owns the mechanism.

### Task 18: System tables

- Targets: the five `cas_*.md` pages: column tables with one-line cells, one value table per enum, two example queries each, run on the stand. `cas_gc.md:63` becomes a table; the four tables of `cas_log.md` become one.

### Task 19: Bucket layout, status and limits

- Targets: `bucket-layout.md` (prefix table, who writes and deletes, what never to touch), `roadmap.md` retitled "Status and limits" with its `slug` kept (what is not available, known limits as a table; limits such as 668 and 255 bytes have their home here).

## Stage 4: developer part

### Tasks 20 to 25: one per page group

Groups: (20) `architecture/index.md`, `storage-layout.md`, `read-path.md`; (21) `part-lifecycle.md`, `replication.md`; (22) `blob-protocol.md`, `manifests-and-refs.md`; (23) `mounts-and-leases.md`, `namespaces.md`, `backend.md`; (24) `garbage-collection.md`; (25) `correctness.md`, `design-history.md`.

- Dispositions used: `keep`, `delete-history`, `delete-duplicate` (a fact told twice inside the developer part keeps one home). Nothing moves out of `docs/`.
- Code check of every statement, code and file names included (`code_ref` must resolve at the base commit; a name that no longer exists is corrected).
- Text that arrived by `move-dev` in Stage 3 is merged into the page's own structure, not left as an appendix.
- `design-history.md`: decisions and their reasons in present tense.
- Terms as `TERMS.md`; the developer part may introduce a deeper term if the glossary lists it.

## Finish

### Task 26: Acceptance and the pull request

- [ ] **Step 1:** Full check run on the final tree: `docs_check.py --slugs-from-tag v26.6.8.20004-1.altinityantalya --max-depth 2`, `ledger_check.py --require-complete` over all ledgers, `terms_check.py` over all pages, `names_check.py`, `promtool` tests. All `OK`.
- [ ] **Step 2:** Every commit of the branch has two check files with `PASS`.
- [ ] **Step 3:** Dispatch a fresh reader in the beginner's role with the prompt of the first novice audit (the thirteen tasks) on the new docs. Pass: every task "found", none "guessing", verdict "yes" on two servers on S3 in a day. Findings go back to the owning task.
- [ ] **Step 4:** Dispatch a fresh documentation expert with the prompt of the first expert audit. Pass: no passage about a state no release had; no fact told at length in two places.
- [ ] **Step 5:** Word counts per section into `AUDIT/RESULT.md` next to the 137 thousand of the start; the list of `CODE-FINDINGS.md` entries and their state.
- [ ] **Step 6:** Write the pull request description by `.github/PULL_REQUEST_TEMPLATE.md` (category "Documentation"); name the four stages and their first and last commits. Show it to the owner. Push and open the draft pull request only on the owner's word.
