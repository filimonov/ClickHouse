# CAS observability: signal evaluation on live runs

Status: draft, 2026-12-12.

Code under test: branch `work/antalya-26.8/cas-observability-on-3076`. It is the observability series ported onto
the PR 3076 tip `7e36707c88cb`, plus a merge of PR 2980. The port is in progress: `master/tmp/obs-on-3076/`.

## Decision {#decision}

Approach C: one pipeline that combines an objective signal audit on live runs with a blind operator study on the same
stand.

1. A question list from SRE practice, written without looking at the code.
2. Scenarios on a local stand built from this branch, with every signal recorded over time.
3. Blind operator agents work on the same stand, with only the binary and the docs.
4. One verdict per signal, plus the list of questions that have no answer.

Reader: an operator who is SRE first (Prometheus, Grafana, alerts) and DBA second (SQL, `system.*`, logs). A false
or missing alert costs the most, because nobody is looking when it fires.

## Intent {#intent}

The observability series changed most of the CAS operator surface:
- metrics: events removed, `cas_requests_total` added, object counters;
- `system.cas_log` and `system.cas_gc_log` reshaped;
- new tables `system.cas_gc`, `system.cas_disks`, `system.cas_pool_members`;
- command output: FSCK, GC RUN, GC REBUILD, DROP POOL MEMBER;
- pool statistics;
- expected S3 answers no longer counted as errors (CAS-76).

The design was checked in review and by tests. No one has checked whether these signals answer the operator's
questions on a real system, whether they are quiet when nothing happens, and whether a person who has not read the
code can read them. This work answers that, before the PR.

## Goals {#goals}

1. **Question list.** The operator's questions about CAS. Each has a priority (P1: needs an alert, P2: dashboard,
   P3: investigation) and the answer an operator expects (number, yes/no, list, cause).
2. **Coverage matrix.** For each question, the signals that answer it and how complete the answer is:
   - full;
   - partial: what is missing;
   - none.
3. **Per-signal verdict, from recorded data.** Every user-visible signal gets one verdict: keep, rename, rewrite
   description, remove, move to `cas_log` / `cas_gc_log`, or add a missing companion. The signals are metrics, async
   metrics, events, `system.cas_*` columns, `cas_log` event types, `cas_gc_log` phase keys and command output fields.
   The evidence for each verdict:
   - did it move in the scenario where it should;
   - did it move at idle (noise);
   - was it zero in every run (dead);
   - is there a threshold that separates the healthy runs from the incident runs (alertable).
4. **Understandability, from the blind study.** Where agents misread a signal, could not find one, or gave up. Plus
   the alert rules they wrote, scored against the recorded incident runs.
5. **Before and after.** Re-check each of the 18 findings of the previous study (`tmp/intents/ux/report/REPORT.md`,
   build `26.8.34.20001`): fixed, partly fixed, or open.
6. **Fix as we go.** Obvious defects are fixed in the branch as soon as the evidence shows them, without waiting
   for the report: a missing or redundant metric, a missing or wrong description, a doc gap, a misleading name. A
   change is obvious when it has one reasonable form and cannot put the Monday PR at risk.
7. **Discussion list.** Non-obvious changes go to the owner with options and costs: new state in GC, new tables,
   behavior changes, anything that could miss the deadline.
8. **Deliverable: the observability PR (or a few PRs).** The ported series plus the fixes, with:
   - improved metric descriptions and operator docs;
   - a "health in five minutes" page;
   - user docs a hurried reader can skim (owner, 2026-12-13). The reader is not a native speaker, has little
     context and reads diagonally. Simple English, short sentences, headings and first lines carry the meaning.
     The docs must answer fast: how to install; how it works, explained to a five-year-old; what lies in the
     bucket; what is special; which problems it solves and which it does not or only partly; how to configure it
     (for example the choice of hash, and raising the compact-part size limit to about 150 MB);
   - example Prometheus alert rules, each tested against the recorded incident runs;
   - two sets of example Grafana dashboards (JSON) built from the signals that passed the evaluation, drawn by
     codex astra:
     - SQL set: the Altinity ClickHouse datasource (`vertamedia-clickhouse-datasource` / Altinity plugin) querying
       `system.*` tables directly;
     - Prometheus set: the metric names and labels that the Altinity clickhouse-operator metrics exporter publishes
       (`chi_clickhouse_event_*`, `chi_clickhouse_metric_*` and the async metrics), so a user of the operator can
       import it as is.
     Both are loaded into Grafana in Docker on the evaluation stand and checked to render real data from the runs.

## Non-goals {#non-goals}

- No product code changes beyond the obvious fixes of goal 6. Larger changes wait for the owner.
- No GC performance measurement, no S3 cost study beyond what a scenario shows by itself.
- No otel.demo: it runs the old signals.
- No dashboard or alert infrastructure in the product: the examples ship as docs and JSON / YAML files.

## Anti-goals {#anti-goals}

- A verdict based on reading the code instead of recorded data.
- Blind agents that saw the source, the specs or this document. That makes the understandability results worthless.
- Scenarios that use failpoints or anything a user cannot do. They show signals no operator will see.

## Constraints {#constraints}

- **Scenarios use user-reachable actions only.** Load, `DROP`, restarts, `SYSTEM STOP/START` commands, container
  stop/pause, network delay through the existing S3 fault proxy (`utils/ca-soak/docker-compose-s3faultproxy.yml`). No
  failpoints.
- **Store.** RustFS locally. At most one short S3 run at small volume, one S3 stand at a time, with the soak
  credentials. Bucket, region and credentials never appear in reports; logs are masked. GCS is not used.
- **Builds.** `cas-pr1` build dirs, under the ninja flock, no `-j`, at least 120 GB free on `/home`.
- **Containers.** No prune; nothing the ledger protects is touched; ports are chosen clear of the protected list.
- **Agents.** One fresh agent per role; reports go to files.

## Approaches considered {#approaches}

- **A. Audit from questions plus live runs.** Gives numbers for noise, dead signals and alert thresholds. Does not
  show whether a person understands a signal.
- **B. Blind operator study.** Gives understandability and missing signals. Without recorded scenarios it cannot
  judge noise or thresholds.
- **C. Both on one stand (chosen).** The stand, the scenarios and the recordings serve both parts. It is the only
  option that covers all four criteria: understandable, alertable, noisy, useful.

## Design {#design}

### Step 0: prerequisites {#step-0}

- The port is done, PR 2980 is merged in, and the release `CAS*` gate is green.
- A `clickhouse` binary from `cas-pr1/build`.
- Docs at the same commit: `docs/en/antalya/cas/`, the `system.cas_*` pages under
  `docs/en/operations/system-tables/`, and the settings pages.

### Step 1: question list {#step-1}

**Author.** A fresh agent gets only the plan for CAS: shared-storage MergeTree with content-addressed blobs on S3, a GC
leader under a lease, multiple servers per pool. It must not read the code, the docs or the existing metrics.

**Areas to cover:**
- availability and health of a disk and a pool;
- write and read path latency and errors;
- GC: progress, backlog, leadership, stuck rounds;
- storage: growth, garbage, dedup, inline share;
- the lease and fencing;
- replicas and pool members;
- S3: errors, throttling, cost drivers;
- integrity: fsck;
- capacity and trends;
- upgrades, migration, configuration in effect;
- incident triage: what happened, when, which table or part.

**Merge.** I merge its list with the questions implied by the `analyzing-cas-health` skill and by the previous study.
Owner review of the list is optional. It is short, and the owner can amend it while the runs proceed.

### Step 2: stand and recording {#step-2}

**Stand.** Built from `utils/ca-soak` compose files:
- 3 servers, one pool on RustFS;
- Keeper;
- the S3 fault proxy in front of the store;
- the soak `cas_log` / `cas_gc_log` configs;
- `gc_shards` at the default.

**Recorder.** One process, writing to the run directory:
- every 15 s: the Prometheus endpoint of each server;
- every 15 s: `system.events`, `system.metrics` and `system.asynchronous_metrics` rows matching CAS, from SQL;
- every 15 s: `system.cas_gc`, `system.cas_disks` and `system.cas_pool_members`;
- at scenario boundaries: `system.cas_log`, `system.cas_gc_log`, `system.errors`, `system.text_log` warnings and
  errors, and the output of `SYSTEM CAS FSCK`.

Each scenario writes its start, end and the times of its events, such as "restart at T", into the same directory.
This lets each signal be cut by phase.

### Step 3: scenarios {#step-3}

Each scenario runs 10–20 minutes, and every server is restarted from a clean pool between scenario groups.

| # | Scenario | What a good signal should show |
|---|---|---|
| S1 | Idle, 30 min, no queries | Nothing moves except GC ticks and lease renewals. Anything else is noise. |
| S2 | Steady insert, select and merge load | Write, read and GC rates; storage growth; dedup. |
| S3 | Burst then drop of tables | Garbage growth, then GC reclaim, with bytes and age. |
| S4 | Duplicate data across tables | Dedup counts and bytes. |
| S5 | Restart of one server under load | A fenced or remounted disk, recovery time, no false integrity alarm. |
| S6 | GC leader killed mid-round | Leadership change, an aborted round, then a new leader's round. |
| S7 | `SYSTEM STOP CAS GC` for 10 min under load | Backlog and age grow; an alertable "GC not running". |
| S8 | Store slowed by the fault proxy (added latency) | Latency signals rise; no false error storm. |
| S9 | Store returns throttling or 5xx through the fault proxy | Retry and error signals; lease at risk; recovery. |
| S10 | Store unreachable longer than the lease TTL | Lease loss, `Code 210` to clients, fence, recovery. |
| S11 | Mutations and `ALTER` under load | Rewrite traffic and garbage from replaced parts. |
| S12 | `SYSTEM CAS FSCK` on a healthy pool | Clean verdict, every measured field filled. |
| S13 | Pool member dropped (`SYSTEM CAS DROP POOL MEMBER`) | Member state change, no stale member in the tables. |
| S14 | Out of this schedule: S2 on S3, small volume | Real store latency and error mix versus RustFS. |

S8–S10 use the fault proxy only. Integrity incidents that a user cannot cause, such as a deleted blob, stay out by the
user-reachable rule.

### Step 4: blind operator study {#step-4}

**Isolation.** Each agent works only through `docker exec` into an operator container. The container has:
- the `clickhouse` client;
- `cas-fsck`, `cas-inspect` and other shipped tools;
- a copy of the docs;
- network access to the stand.

The agent's prompt names that container as its only working place. The prompt does not mention the source tree, the
specs or this document. The controller checks the agent's transcript for reads outside the container, and a run that
broke isolation is discarded.

**Tasks.** Each agent, in order:
1. From the docs alone: what CAS is, what to monitor, and the five most important alerts. Its expectations are written
   before it touches the system.
2. A health check of the running stand during S2: is it healthy, and how do you know.
3. Incident triage. During one of S5–S10, the agent does not know which. It is told only "users report errors" or
   "storage grows". It names the cause and the evidence.
4. Writing alert rules: Prometheus expressions or SQL checks, each with a threshold.
5. Its own findings, in the format of the previous study: what it tried, what happened, why it hurts, what it
   expected, evidence, severity.

**Agents.** Two, on different cheaper models (Sonnet and Haiku), each on its own runs. Their findings are compared: where both stumble, the problem is
real.

### Step 5: scoring and report {#step-5}

**Per signal.**
- **Noise:** its change in S1. A counter that grows with no activity, or a gauge that changes with no cause.
- **Dead:** zero or constant in every scenario.
- **Responsive:** it moves in the scenarios where the question it serves changes.
- **Alertable:**
  - a fixed threshold exists that is crossed in the incident scenarios and never in S1, S2, S4 and S12;
  - for signals that need a rate, the rate works.
- **Understood:** a blind agent used it correctly, misread it, or never found it.

**Alert rules.** The blind agents' rules are replayed against the recordings. For each rule: true and false fires,
and the time from incident to fire.

**Report.** Russian, tables, published as a private artifact:
- the question list with coverage;
- the per-signal verdict table;
- the alert rule results;
- before-and-after for the 18 old findings;
- the proposed changes, each with a place: this branch or a backlog task.

Raw recordings stay in the run directory, not in git.

## Calls made after the builder check {#calls}

These are design calls, open to owner correction.

- **Audit runs and study runs are separate.** Every scenario runs once without agents: these recordings alone feed
  noise, dead and threshold verdicts, because agent queries would pollute S1 and S2. The blind study repeats S2 and
  the incident scenarios; each agent gets its own run of its incident.
- **Prometheus on the stand.** A Prometheus container scrapes every server every 15 s in all runs and keeps its data
  per run. Agents can query it and test their expressions. Their alert rules are replayed against the audit runs'
  Prometheus data with `promtool` or range queries, so `rate()`, `for:` and `absent()` behave as in production. The
  SQL recorder stays for `system.*` tables, which Prometheus does not see.
- **Fourth verdict class: not exercisable.** A signal that only a non-user-reachable fault can move (deleted blob,
  corruption, failpoint) is not called dead. It gets "not exercisable here", with its unit or integration test named
  as evidence that it fires. The report lists these apart, because their alerts are the ones live runs cannot test.
- **Lease at its default.** S10 uses the default lease TTL (40 s in the source; confirm on the target) and renewal period, so lease signals are judged as
  an operator sees them.
- **A product bug found during a run.** The scenario stops; its signals are marked "unevaluable in this run"; the bug
  gets a root cause or a backlog task and is reported to the owner at once. The other scenarios continue.
- **Two kinds of misread.** The report separates "the doc says something wrong or nothing" from "the signal itself is
  unclear", because they lead to different fixes.

## Schedule and scope {#schedule}

Owner, 2026-12-12 (Saturday evening): first results Sunday afternoon, intermediate results Sunday evening, PR on
Monday. Later work is polish only, so the main mass of names and descriptions must be settled by Monday.

| When | What |
|---|---|
| Saturday night | Port finishes. In parallel: question list (Step 1), stand, recorder, Prometheus and scenario driver tested on any existing binary. Then the branch binary is built. |
| Night | Audit runs S1-S13 unattended, one after another. |
| Sunday morning | Blind study: two agents on cheaper models, each on its own stand copy. A mid-tier operator is closer to the real reader than the strongest model. |
| Sunday afternoon | First results: question coverage and the noise / dead / responsive table from the audit runs. |
| Sunday evening | Intermediate results: blind study findings, alert replay, per-signal verdicts, proposed changes ranked by what must be fixed before the PR. |
| Monday | Agreed renames and description fixes, gates, clean history, PR. |

Cuts for this schedule: S14 (S3) is out; S11 merges into S2 and S13 into S5 if the night runs late.

## Left to the builder {#left-to-builder}

- Exact load generator: soak cards or a small script. Ports, container names, file formats of the recorder.
- Exact fault proxy settings for S8–S10 and the lease TTL used in S10. A short TTL is allowed so that S10 fits the
  run time.
- Which two models run the blind study.
- How the agents' alert rules are replayed against the recordings.

## Open questions {#open-questions}

None at the time of writing.
