# Upload-stop stand

Three servers on one RustFS pool, a cluster named `scn`, a server-wide write limit, and a choice of local or S3 staging.
Cards S49 to S58 run on it. It lives apart from the stock compose files because it needs per-run generated configs.

`scn.py` brings the stand up fresh, runs one card through `scenarios.run.run_one`, archives the server logs and
removes the stand with `docker compose down -v`. S53 starts three servers, every other card two.

## Run a card {#run}

From `utils/ca-soak`. `--workdir` holds everything the run writes: generated compose file and configs, server logs,
run directories (`runs/`), `RUN_HISTORY.md` and `BACKLOG.md`. Nothing is written under the repository.

```bash
export CA_SOAK_CLICKHOUSE_BINARY=/path/to/clickhouse
W=/path/to/scratch/upload-stop

# one card, local staging
python3 stands/upload_stop/scn.py S49 --workdir $W --staging local
# the same card on S3 staging
python3 stands/upload_stop/scn.py S49 --workdir $W --staging s3

# all ten, sequentially, local staging (S58 needs the shaped link)
for s in S49 S50 S51 S52 S53 S54 S55 S56 S57; do
  python3 stands/upload_stop/scn.py $s --workdir $W --staging local || true
done
python3 stands/upload_stop/scn.py S58 --workdir $W --staging local --link
```

Every server also has a local disk `local1` and two storage policies: `pol_move` (hot `local1`, cold `ca`,
`perform_ttl_move_on_insert = 0` on the cold volume; used by S57) and `pol_local` (`local1` only; the sending replica of S58).

S49 and S50 check that the server runs the requested staging backend, so run them once per backend.
The last line of output is `RESULT <card> PASS|FAIL|INCONCLUSIVE`; the exit status is 0 on PASS, 1 on FAIL and 3 on INCONCLUSIVE.

| Option | Default | Meaning |
|---|---|---|
| `--workdir` | required | scratch directory |
| `--binary` | `$CA_SOAK_CLICKHOUSE_BINARY` | server binary, mounted over `/usr/bin/clickhouse` |
| `--project` | `cas-upload-stop` | docker compose project; containers are `<project>-ch1-1`, ... |
| `--port-base` | 27700 | server N listens on HTTP port base+10N+1 (27711, 27721, 27731) |
| `--staging` | `local` | `local` or `s3`; sets `cas_staging_backend` |
| `--nodes` | 3 for S53, else 2 | servers to start |
| `--param k=v` | none | card parameter override, repeatable |
| `--seed`, `--scale`, `--duration` | 1, `dev`, `15m` | as for `python3 -m scenarios.run` |
| `--link` | off | put a rate-controlled TCP proxy (`throttle_proxy.py`) between server 1 and the object store. Control: `http://127.0.0.1:<port-base+75>/rate?bps=N` and `/stats`; the card reads the address from `SCN_LINK_CTL`. S58 needs it: the server-wide write limit does not pace the upload of a fetched part. |
| `--keep` | off | leave the stand running after the card |

## Take it down {#down}

`scn.py` removes the stand itself unless `--keep` was given, or the run was killed. Then:

```bash
docker compose -p cas-upload-stop -f $W/compose.yml down -v --remove-orphans
```

## Files {#files}

| File | Role |
|---|---|
| `gen_stand.py` | writes `compose.yml` and per-server `conf/` into the workdir from `configs/storage_conf_*.xml` |
| `scn.py` | stand lifecycle and card runner |
| `throttle_proxy.py` | the `--link` proxy: one shared token bucket on the upload direction, 64 KiB receive buffer so a sender cannot park megabytes in it |

The pool is fresh per run: every run starts with `down -v`.
