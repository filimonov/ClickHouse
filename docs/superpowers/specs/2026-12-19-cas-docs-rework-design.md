# CAS documentation rework: design

Rebuild the CAS user documentation around a new table of contents, in one pull request whose commits follow four stages. The user part becomes compact and readable by a beginner. The architecture part stays extensive, is marked "for developers", and gets fact checks, deduplication and style fixes only. No true fact is lost: what is too deep for an operator moves to the developer part.

Inputs: two independent audits of 2026-12-19, in `docs/superpowers/cas/reports/2026-12-19-docs-audit/`:
- `EXPERT-REVIEW.md`: a documentation expert's review. Page map, about 270 history passages listed per page (appendix A), duplicated explanations, terminology table, a proposed table of contents.
- `NOVICE-REVIEW.md`: a beginner's attempt to deploy from the docs alone. Thirteen tasks, glossary gaps, "is this true today?" list.

## Why {#why}

- The set grew from 51 thousand words in release 26.6 to 137 thousand. Most growth is in operator pages.
- After the overview and the quick start, the reader lands in text written for developers of CAS. There is no page that explains how CAS works in plain words, and no glossary.
- Pages narrate development: what a pull request changed, names used in the middle of 26.8 development, test-stand anecdotes. No user ever ran those states. The only earlier release is 26.6.
- The same thing is told in several places, differently: lease arithmetic in five places, the 26.6 upgrade in five, health checks in three. Two pages contradict each other on upgrade order (`migration.md:178` against `configuration.md:587`).
- A beginner could not deploy two servers on one bucket in a day. Missing: a replica walk-through, request cost, one upgrade path.

## Goals {#goals}

1. A beginner can go from the overview to two replicas on one S3 bucket, then operate, back up and upgrade them, using the user part alone.
2. The docs state current behaviour in one voice. Notes about 26.6 are short and sit where they matter; the upgrade page holds the rest.
3. Each fact has one home. Other pages link to it.
4. Every factual statement in the final text agrees with the code at the base of the pull request.
5. One name per concept across all pages.
6. Nothing true and non-duplicate is lost.
7. The developer part is clearly separated and marked.

## Product position the docs must state {#product-position}

Owner's statements of 2026-12-19. The docs say them plainly on the overview and build the set-up path around them:

- The main use of CAS today is a second, cold tier of a storage policy. The recommended path, the walk-through and the examples use a hot local or plain S3 tier in front of a CAS tier.
- Other uses are experimental for now: CAS as the only or primary storage, and dynamic scaling of servers on a shared pool. The docs describe them, mark them experimental, and do not lead with them.
- A cluster with many shards uses a separate pool per shard: the pool prefix ends in the shard (`{shard}` in the `endpoint`), so each shard has its own GC. One GC serves one pool, and it cannot keep up with the writes of tens of servers from different shards. The page "Plan a deployment" states the advice and the reason, and "Two servers, one bucket" uses a prefix with `{shard}`.

The exact spelling in the configuration (which key carries the pool prefix, how the macro expands) is checked against the code like any other fact.

## Non-goals {#non-goals}

- No change to server code, settings, messages or system tables. A doc statement that disagrees with the code is fixed in the docs. If the code looks wrong, it is listed in the report of the work, not changed.
- No shrinking target for the developer part.
- No new product features described ahead of the code.
- No rework of docs outside `docs/en/antalya/cas`, the `cas_*` system table pages, the CAS parts of `clickhouse-disks.mdx`, and `utils/cas-monitoring/README.md`.

## Anti-goals {#anti-goals}

- A smaller set that dropped facts an operator needs.
- A changelog inside the docs.
- A user page that needs the developer part to be understood.
- A pull request nobody can review: each commit must be reviewable on its own.

## Constraints {#constraints}

- One pull request to `antalya-26.8`. Commits follow the four stages below, in order. Within a stage, one commit per page or page group.
- Base: a tree that already contains pull requests 3144, 3166 and 3167, because all three change the same pages. If they are not merged when work starts, the branch starts from a merge of their heads, carries their commits, and the pull request stays a draft until they merge. The ledger cites pages by the commit of that starting tree and line. The audits cite a snapshot taken before the last changes of 3166 and 3167, so their line numbers are a guide, not an address.
- Repository rules for `docs/`: every heading has an explicit `{#anchor}`; a new file has the front matter block (`description`, `sidebar_label`, `sidebar_position`, `slug`, `title`, `doc_type`); names from SQL, classes, functions and log text are in backticks; function names without parentheses.
- Prose follows the project writing standard: point first, short sentences, common words, tables for options, no hype, no private references, paragraphs of at most four sentences.
- Things outside the docs point into them and must keep working: alert rule annotations and their `promtool` fixtures, dashboard panel descriptions and the kit README cite doc pages and anchors. Each commit that moves an anchor updates those references in the same commit.
- A page that existed in 26.6 and survives keeps its `slug`. The 26.6 page set is the one at tag `v26.6.8.20004-1.altinityantalya`.
- Supported stores are stated as the docs state them today; the rework makes no new product claim. The bucket checklist and the ready IAM policy are for AWS S3. GCS keeps its current status wording (implemented, release gate pending) in a short section, with the request details in the developer part. A pool on local object storage is for tests and development.

## Approaches considered {#approaches}

| Approach | What | Why not, or why |
|---|---|---|
| A. Edit in place | The expert's nine steps, one pull request each, every page fixed where it lies | Rejected: the structure changes slowly, duplicates cannot be removed before pages are re-cut, the missing middle layer arrives last |
| B. New tree in one step | Inventory all facts, write the user part from scratch, one large commit | Rejected: one change of tens of thousands of words cannot be reviewed |
| C. Skeleton, then move section by section | Deletions first, then the new table of contents with the missing pages, then each user section moved with a fact ledger, then the developer part | Chosen by the owner, delivered as one pull request with the stages as commits |

## Design {#design}

### Target table of contents {#target-toc}

Sizes are guides in words, not limits.

| Section | Page | Holds | Size |
|---|---|---|---|
| Start | Overview | What CAS is, why, the main use (a cold tier) and the experimental ones, when not to use it, status, page map | 1200 |
| Start | Quick start | One server on a local disk, first table, checks with expected output | 1200 |
| Start | How CAS works | The main ideas in plain words and pictures: blob, manifest, pool, pool member, mount lease, GC round; what happens on insert, merge, drop, restart. Ends with the glossary: every term once, with a link to its depth page | 3000 |
| Set up | Bucket requirements | Checklist first, supported stores, rights with a ready IAM policy, what must not run on the bucket | 1800 |
| Set up | Two servers, one bucket | Walk-through with a hot tier and a CAS cold tier: whole configs of both servers (what is equal, what differs), a pool prefix per shard, `ReplicatedMergeTree` DDL, a TTL move, verification | 1500 |
| Set up | Plan a deployment | The cold tier as the recommended layout; one pool per shard and why; server ids; caches; the few settings to decide; the experimental layouts | 1500 |
| Operate | Daily health | One table: check, SQL, metric, alert rule, healthy value. Then the bad states | 2000 |
| Operate | Monitoring and alerts | The dashboards kit, every alert rule with meaning and action | 3000 |
| Operate | Backup and restore | `BACKUP`, `RESTORE`, replicated tables, verification, `FREEZE` | 1200 |
| Operate | Capacity and cost | Objects per part, bucket size against data, request rates of inserts, leases and GC, when space returns | 1200 |
| Operate | Upgrade from 26.6 | One ordered runbook with points of no return, and the 26.6 to 26.8 name table | 2000 |
| Operate | Move data to and from CAS | `MOVE PARTITION`, TTL moves, replicated tables, rollback | 1200 |
| Operate | Add and remove servers | Server ids, removing a member, a server that never returns | 1800 |
| Operate | Troubleshooting | Symptom index by area; one-line cells that link to procedures | 4000 |
| Operate | Investigation | SQL recipes over the log tables; what to collect for a bug report | 3000 |
| Reference | Settings | Setting, type, default, range, reload or restart, one-line meaning | 4000 |
| Reference | `SYSTEM CAS` statements | Syntax, privileges, effect, output, errors | 2500 |
| Reference | Offline tools | `clickhouse-disks` CAS commands: flags, output, exit codes | 1500 |
| Reference | System tables | The five `cas_*` pages | 7000 |
| Reference | Metrics and events | Every metric and event once: name, type, unit, Prometheus name, meaning | 2500 |
| Reference | Error messages | Message, code, meaning, link to the fix | 1500 |
| Reference | Bucket layout | Prefix table, who writes and deletes, what never to touch | 1200 |
| Reference | Status and limits | What is not available, known limits | 400 |
| For developers | The architecture pages | Mechanisms, invariants, protocols, GC phases, verification, design decisions | no target |

The user part is about 50 thousand words. Every page of "For developers" starts with one line that says who it is for, and the sidebar group is labelled "For developers".

### What happens to existing text {#disposition}

Every passage gets exactly one disposition:

| Disposition | Applies to |
|---|---|
| Keep | Current behaviour, at the right depth for its page |
| Move to its home | Current behaviour told on the wrong page; the other places become a link |
| Move to "For developers" | True, not a duplicate, too deep for an operator: algorithms, protocol steps, proofs, per-phase costs, internals of rebuild |
| Shorten to a 26.6 note | A difference from release 26.6 that a user can meet: one or two lines in place, or a row on the upgrade page |
| Delete as history | A state no release had: changes between pull requests, names used during 26.8 development, removed counters listed as removed, test-stand provenance, pull request and task numbers |
| Delete as duplicate | The same fact stated at its home; the ledger names that home |

The developer part follows the same rule, and nothing true leaves `docs/`: code and file names, proofs, per-phase cost tables, the model table and the retry controller detail stay there, checked against the code. History is deleted there too. `design-history.md` stays as a page of decisions and their reasons in present tense; the story of how they were reached goes.

### Fact ledger {#fact-ledger}

Before a page is reworked, its facts are listed: one row per factual statement (source page and line, the statement in a few words). After the rework each row has a disposition and, unless deleted as history, the new page and anchor. The ledger is a set of files under `docs/superpowers/cas/reports/2026-12-19-docs-audit/ledger/`, one per source page, committed with the stage that completes it. A stage is not done while a row has no disposition.

### Check against the code {#code-check}

Each fact in the final text is checked against the code at the base of the pull request: setting names, defaults, ranges and reload behaviour; column names and types; statement syntax and output; metric and event names; error codes and message text; limits; the order of steps in procedures; what each state means. The ledger row records the file and line that confirm it. A statement that cannot be confirmed is removed or reworded to what the code shows. Procedures that an operator will run (quick start, two servers, upgrade, moving data, removing a server) are executed once on a local stand, and the commands and outputs shown in the docs are the real ones. The stand is local: servers in containers with an S3-compatible store that supports conditional writes (RustFS, as the project's test stands use), the release image `altinity/clickhouse-server:26.6.8.20004.altinityantalya` for the 26.6 side of the upgrade, and a server built from the base of the pull request. Request counts for the cost page are read from the server's own request counters on that stand; they do not depend on the store. Prices are not quoted: the page gives requests per operation and how to read them on a live server.

When the code and a documented procedure disagree, the docs describe what ran correctly on the stand. When what the code does looks wrong or unsafe, the work on that page stops at a note and the case goes into `docs/superpowers/cas/reports/2026-12-19-docs-audit/CODE-FINDINGS.md` for the owner; the page is finished after the owner's answer.

### Terms {#terms}

One name per concept, fixed in the glossary first and then applied everywhere. The audit lists the synonyms found (section 6.5 of the expert review). `CAS` means the product only; compare-and-swap is "conditional write". A word with several meanings keeps one and the others get a qualified name ("pool format generation", "GC snapshot generation").

### Commits {#commits}

| Stage | Commits | Content |
|---|---|---|
| 1. Deletions and mechanics | 2 to 4 | Delete history no release had; fix broken anchors and wrong counts; resolve the upgrade-order contradiction to what the code and the migration tool do. No new text |
| 2. Skeleton | 4 to 6 | Section layout and sidebar order; "For developers" marking; the new pages: "How CAS works" with the glossary, "Two servers, one bucket", "Capacity and cost". Each new page is complete when committed: its facts are checked against the code and its procedure has run on the stand |
| 3. User sections | one per target page or small group | Set up, Operate, Reference: ledger, code check, the new page, deep material moved to the developer part, references from rules and dashboards updated |
| 4. Developer part | one per page or small group | Code check, duplicates removed, terms and style |

After every commit: no link or anchor inside the CAS docs is broken, and the alert rule tests pass.

### Two checks after every commit {#per-commit-checks}

Each commit of stages 1 to 4 passes two independent checks before the next commit starts. A reviewer who did not write the commit does each one, from the diff, the ledger and the code, not from the author's summary. Findings are fixed in a new commit, and that commit is checked again.

**Correctness of the change.**
- Nothing important is lost: every ledger row of the touched source text has a disposition, and each "delete as duplicate" row names a home that really holds the fact.
- No fact is distorted: each moved or reworded statement still says what the source said and what the code does. The reviewer samples the code references of the ledger and re-derives at least one in five.
- Each "delete as history" row is a state no release had. A difference from 26.6 that a user can meet is not history.
- References from alert rules, dashboards and the kit README still resolve.

**Quality of the result.**
- Language: plain engineering English that a non-native reader follows. Short sentences, common words, one idea per sentence, no undefined term, no internal jargon, identifiers or task numbers.
- Navigation: the page says in its first lines what it is for and who it is for; headings alone give the outline; a reader reaches the page from the overview in at most two steps; every term links to the glossary at first use.
- "Follow me": every task page can be done by copying. Queries are complete and runnable as shown, with the expected output. Configurations are whole blocks that a reader can take, not fragments, with the values to change marked. Each procedure ends with a check that tells success from failure.
- Reference pages are tables with one-line cells; anything longer is a link.
- No fact is told at length in two places.

The reviewer's verdict and findings for each commit go to `docs/superpowers/cas/reports/2026-12-19-docs-audit/checks/`, one file per commit.

### Done when {#done-when}

- A fresh reader in the beginner's role repeats the thirteen tasks of the novice audit on the new docs: every task is "found", none needs guessing, and the verdict on "two servers on S3 in a day" is yes.
- A fresh documentation review finds no passage about a state that no release had, and no fact told at length in two places.
- Every ledger row has a disposition; every kept or moved fact has a confirming code reference.
- The five procedures ran on a stand as written.
- Every commit has its two check files with a passing verdict.
- The terms table has one name per concept, and a search for the retired names finds none outside the glossary's "also called" notes.
- Link check, `promtool` tests and the docs style checks pass.

## Left to the implementer {#left-to-implementer}

- The exact page file names, slugs of new pages and sidebar positions.
- The split of commits inside stages 3 and 4.
- The chosen name for each concept in the terms table, except the two fixed above.
- The pictures of "How CAS works".
- How the docs site handles a moved page (redirects or stubs), after checking what the site supports.

## Risks {#risks}

- Capacity and cost needs numbers. Use figures that can be derived from the code or measured on a stand; state the conditions. No estimates presented as facts.
- The upgrade runbook must be right. It is executed on a stand with a 26.6 pool before it is written down.
- The three open pull requests keep changing the same pages until they merge. Rebuild the ledger rows of a page if its source changed after its ledger was taken.
