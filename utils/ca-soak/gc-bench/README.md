# GC benchmark on the ca-soak stand

Runs the `main` soak profile against one server binary for a fixed time, samples the introspection tables every
five minutes, and leaves the stand up so `system.cas_gc_log`, `system.blob_storage_log` and `system.cas_log` can be
queried afterwards. Two binaries are compared by running the same seed on two stands.

The stand: two ClickHouse replicas, one Keeper, one RustFS with one shared CAS pool, all in docker
(`../docker-compose.yml`). The harness and its options are described in [`../README.md`](../README.md).

## Requirements {#requirements}

- Linux x86-64, docker with `docker compose`, about 30 GB free disk per stand, 8 GB RAM per stand.
- Python 3 with `pip install -r ../requirements.txt`; `curl` for the collector.
- A ClickHouse binary built from the tree under test (`ninja -C build clickhouse`). It is bind-mounted into the
  stock `clickhouse/clickhouse-server` image, so no image build is needed. Copy it out of the build directory first:
  a rebuild during the run would replace the binary under running servers.
- Free host ports `BASE+10`, `BASE+11`, `BASE+20`, `BASE+21` for every stand (`ss -ltn | grep 235`).

## One run {#one-run}

```bash
REPO=/path/to/ClickHouse                      # checkout that holds utils/ca-soak
BIN=/path/to/copy/of/clickhouse               # binary under test
NAME=pr2534                                   # any label
BASE=23500                                    # port base; HTTP of server 1 = BASE+11, of server 2 = BASE+21
D=/path/to/runs/run-$NAME; mkdir -p $D

cd $REPO/utils/ca-soak
nohup python3 -m soak.run --profile main --duration 2h --seed 20261203 --no-chaos --keep-stand \
    --project gcbench-$NAME --port-base $BASE --binary $BIN --run-dir $D > $D/stdout.txt 2>&1 &

# when $D/run.log shows "PHASE 3 timeline", start the collector
nohup gc-bench/collect.sh $D/collect 300 $((BASE+11)) $((BASE+21)) > $D/collect.out 2>&1 &
```

- `--seed 20261203` is the seed of every run in this benchmark; keep it to compare with them.
- `--no-chaos`: no faults, so the round times are comparable.
- `--keep-stand`: the containers stay after the verdict. `run.log` prints the command that removes them
  (`docker compose -p gcbench-$NAME ... down -v`).
- The load runs for `--duration`, then the harness settles and drains the pool. The run is over when `run.log`
  has a `RESULT=` line. Stop the collector with `touch $D/collect/stop`.
- Garbage for GC appears about 9 minutes in. Rounds with more than 10000 blob bodies start about 20 minutes in.

## Object store modes {#object-store-modes}

RustFS syncs every commit step by default (`RUSTFS_DURABILITY_MODE=strict`) and runs at most 8 syncing operations
per drive. On one NVMe that caps the whole server at about 110 to 150 writes or deletes per second, and a
`DeleteObjects` request of 1000 keys takes 7 to 8 s, longer than `cas_attempt_timeout_ms` (5 s).

| Stand | Command line addition | Use |
|---|---|---|
| RustFS 1.0.6, `strict` (the default of `../docker-compose.yml`) | none | A slow store. Every 1000-key batch delete times out and is sent again. |
| RustFS 1.0.7, `relaxed` | `--compose-file docker-compose.yml --compose-file gc-bench/compose.rustfs-1.0.7-relaxed.yml` | A fast store: about 1100 deletes per second, a 1000-key batch in 0.2 s. |

`--compose-file` replaces the default list, so `docker-compose.yml` must be named first.

## A/B of two binaries {#ab}

Start two runs at the same time, each with its own `NAME`, `BASE` (for example 23600 and 23700), `BIN` and run
directory, the same seed and the same compose files. Running them in parallel gives both the same host load.

## Reading a run {#reading}

`P` is the HTTP port of a server. The GC leader is the server whose `rounds.sql` output has rows.

```bash
curl -s "http://127.0.0.1:$P/" --data-binary @gc-bench/rounds.sql        | column -t -s$'\t'   # rounds: time, counts, status, error
curl -s "http://127.0.0.1:$P/" --data-binary @gc-bench/store_errors.sql  | column -t -s$'\t'   # store answers per ten minutes
curl -s "http://127.0.0.1:$P/" --data-binary @gc-bench/phase_x_blob.sql  > phase_x_blob.tsv    # requests of every phase of every long round
docker exec gcbench-$NAME-ch1-1 grep -c 'delete chunk job failed' /var/log/clickhouse-server/clickhouse-server.log
docker exec gcbench-$NAME-ch1-1 grep 'Conditional batch delete' /var/log/clickhouse-server/clickhouse-server.log
```

- `phase_x_blob.sql` joins the `PhaseFinish` rows of `system.cas_gc_log` (end = `event_time_microseconds`, start = end
  minus `duration_microseconds`) to `system.blob_storage_log` by time. Columns: round, phase, phase seconds,
  background flag, thread, object class, request type, error class, count, summed request time, seconds with
  activity, requests per second of the phase.
- `system.cas_disks` shows whether the disk is live (`state`, `state_detail`, `last_lease_renewal_error`).
- The collector writes `events.tsv`, `gc_log.jsonl`, `cas_log_agg.tsv`, `blob_agg.tsv`, `parts.tsv` into
  `$D/collect`. The harness drops old `system.cas_log` partitions during the run; `cas_log_agg.tsv` keeps the counts.

## Reproducing the batch-delete overload {#batch-delete-overload}

Binary: https://github.com/Altinity/ClickHouse/pull/2534 at `83e331483a1a`. Stand: RustFS 1.0.6, `strict`
(no extra compose file). Run as in [one run](#one-run).

| Minutes from start | What `rounds.sql` and `store_errors.sql` show |
|---|---|
| 11 to 17 | Rounds pass; every body is counted `absent`, none `deleted`: the aborted attempt removed it, the repeat got `Gone` |
| 22 | First `Aborted` round: `removeManyByConditional ... gave up at the policy deadline after 16 attempt(s)`; 12 chunks of 1000 keys |
| 50 | 52 chunks, 51 failed; 888 thousand delete keys timed out in ten minutes, none answered |
| 65 to 75 | `The service is unavailable` on ordinary requests; rounds fail on `head` and on the GC lease; mount lease renewals take up to 280 s and the disks go `WritesPaused` |

The control binary (the base of the PR) on the same stand has no aborted round.

## Drain bench {#drain-bench}

Measures GC alone: a fixed backlog of garbage, no load while GC runs. Use it to compare binaries or settings; the soak
A/B above is too noisy on a cloud store (two identical stands made 729 and 2293 inserts in one round of runs).

```bash
export GCB_WORK=$PWD/tmp/gcb            # run directories, profiles
export GCB_S3_BUCKET=<bucket> GCB_S3_REGION=<region>   # for STORE=s3; keys from configs/aws.env
cd utils/ca-soak/gc-bench

# one stand, by hand: stores are rustfs (1.0.7, relaxed), rustfs-strict (1.0.6), s3, gcs
./standup.sh d-s3-base s3 /path/to/clickhouse 24600
python3 drainbench.py d-s3-base 24600 12000            # 12000 unique blobs
./finish.sh d-s3-base 24600                            # profiles into $GCB_WORK/profiles, stand removed with its volumes

# a series on one store, one stand at a time
./drainseries.sh d1 s3 24600 12000 base=/path/a/clickhouse new=/path/b/clickhouse new48=/path/b/clickhouse:conc48
DRAIN_ARGS=--mixed ./drainseries.sh m1 s3 24600 12000 base=/path/a/clickhouse new=/path/b/clickhouse
./drainres.sh 'd1-*' 'm1-*'                            # one line per run
python3 summ.py d1-s3-base d1-s3-new                   # phase shares and ReduceBlobReferences waits
```

| Mode | Backlog | Rounds |
|---|---|---|
| default | one table, wide parts of 12 random `String` columns (13.75 blobs per part, every blob unique), `TRUNCATE` | background GC, started after the truncate |
| `--mixed` | partition 1 is dropped and condemned first; then partition 2 (unique) and partition 3, whose content partition 4 keeps, are dropped | manual (`SYSTEM CAS GC RUN`), GC stays stopped |

- `--mixed` gives the round that the default mode cannot: pending rows from the first wave interleaved with candidates,
  part of which keep a reference and are not taken.
- Result: `runs/NAME/drain.json`. Compare `condemned / round_seconds` (blobs per second of round time); `drain_s` of
  the default mode also contains the waits between rounds.
- A config name after `:` mounts `prof/NAME.xml` into both servers: `conc32`, `conc48` (`cas_gc_io_concurrency`),
  `global_profiler` (all threads sampled at 10 Hz; `finish.sh` then saves stacks of the round thread and the pool
  threads by phase into `profiles/NAME.trace_by_phase.tsv`). Join names with `+`.
- One stand per store at a time: stands on one local RustFS disk or one uplink disturb each other.
- `TRUNCATE` is slow on cloud stores (0.3 s per part on S3, 0.63 s on GCS); it is not part of the measurement.

Results of 2026-12-03, blobs per second of GC round time (PR https://github.com/Altinity/ClickHouse/pull/3000):

| Binary | S3 unique | S3 mixed | GCS unique | GCS mixed | RustFS unique | RustFS mixed | RustFS `strict` unique |
|---|---|---|---|---|---|---|---|
| base `c4d694a2e371` | 52, 53 | 17 | 34 | 14 | 1560 | 735 | 68 |
| + candidate `HEAD` slots freed | 52 | 25 | 32 | 20 | 1615 | 877 | |
| + one read-ahead window per kind of `HEAD` | 50 | 39 | 33 | 26 | 1597 | 1075 | 68 |
| + pool 32 | 78 | | 54 | | 1699 | | |
| + pool 48 | 99 | 60 | 71 | 52 | 1684 | 1165 | 69 |

Backlog: 11340 blobs unique and 7617 mixed on S3 and GCS, 189089 and 189516 on RustFS, 18245 on `strict`.
