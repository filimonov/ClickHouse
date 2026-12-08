# CAS Grafana dashboards

Two dashboards for Grafana 12 with the Altinity ClickHouse datasource (`vertamedia-clickhouse-datasource`, tested with 3.4.12):

| File | Dashboard | For |
|---|---|---|
| `dashboards/cas-overview.json` | `CAS / Overview` | people who run the cluster: six status tiles, plain language |
| `dashboards/cas-drilldown.json` | `CAS / Drilldown` | support and CAS developers: GC, write path and S3 detail as collapsed rows |

## Import {#import}

Grafana → Dashboards → New → Import → upload the JSON, pick the ClickHouse datasource. Both boards share the variables `datasource`, `cluster`, `host`, `disk`; `disk` lists CAS disks from `system.cas_gc_log`.

The datasource user needs:

```sql
GRANT SELECT ON system.* TO grafana;
GRANT REMOTE ON *.* TO grafana;   -- every query reads through clusterAllReplicas('<cluster>', system.<table>)
```

Retention: the boards read `metric_log`, `asynchronous_metric_log`, `cas_gc_log`, `cas_log`, `blob_storage_log`, `part_log`, `query_log`. Keep at least 7 days for the tiles' baselines.

## Editing {#editing}

The Python definitions are the source of truth (`casgrafana/overview.py`, `casgrafana/drilldown.py`); the JSON is built from them.

```bash
cd utils/cas-grafana
python3 -m unittest discover -s tests -t .      # unit tests
python3 build_dashboards.py                     # writes dashboards/*.json
python3 check_dashboards.py                     # offline checks (metric names exist, banned signals absent, descriptions, links)
python3 push_dashboards.py --message "why"      # uploads the two owned uids (cas-overview, cas-drilldown) to the Grafana in local.env
python3 verify_on_grafana.py --range 7d         # runs every panel query through /api/ds/query and reports errors and empty results
python3 export_dashboards.py                    # downloads what Grafana stores into dashboards/*.exported.json for diffing
```

The tests and `check_dashboards.py` check names against the server sources of this checkout. Set `CAS_SOURCE_ROOT=<path>` to check against another checkout, for example a branch with a newer schema.

`local.env` (gitignored; copy `local.env.example`) holds `GRAFANA_URL`, `GRAFANA_DS_UID`, `GRAFANA_CLUSTER` and, if the Grafana needs auth, `GRAFANA_TOKEN` or `GRAFANA_NETRC`. The scripts never print these values.

Edits made in the Grafana UI are experiments: port them into `casgrafana/overview.py` or `casgrafana/drilldown.py`, rebuild, push.

## Rules the checks enforce {#rules}

- Every `ProfileEvent_*` / `CurrentMetric_*` name exists in `src/Common/ProfileEvents.cpp` or `src/Common/CurrentMetrics.cpp`.
- Never used: `S3ReadRequestsErrors` (counts blob HEADs that found no object on a CAS disk), `CASGCPendingReclaim_*` (no longer emitted; use `CASBlobsCondemned_*` and `CASBlobsCondemnedStoredBytes_*`), `CASGCLastSuccessAgeSeconds_*` (0 means both "just now" and "never").
- The `Pool:` rows read asynchronous metrics `CAS<Name>_<disk>` from `asynchronous_metric_log`. Metric names are checked against `CasDiskMetrics.cpp`: the `kFsckMetricFields` list, the `poolMetricDescription` keys and whole `CAS...` string literals. The check does not prove a metric is emitted. A metric that is absent shows no data, never 0.
- Every query reads through `clusterAllReplicas('$cluster', …)`, uses `$timeFilter` (except `/* now */` queries and the live views `system.cas_pool_members`, `system.cas_disks` and `system.cas_gc`) and ends with `SETTINGS skip_unavailable_shards = 1`.
- Every panel has a description; Overview descriptions use no CAS-internal terms; every Overview tile links to the Drilldown.
- Tile sums are NULL-guarded so an empty range shows grey "no data", not green.
- Table-format queries carry time as `toUInt64(event_time) * 1000` (rendered with the `dateTimeAsIso` unit): the plugin backend pivots any `DateTime` column into a time series and returns nothing for a table of strings.

## Plugin behavior worth knowing {#plugin-behavior}

- `/api/ds/query` drops rows outside the request's `from`/`to` when the result has a `DateTime` column; `verify_on_grafana.py` sets the range to its window.
- Per-object request counts are the labelled family `cas_requests_total` in `system.dimensional_metrics` (Prometheus: `ClickHouseDimensionalMetrics_cas_requests_total`). It is cumulative per server process and absent from `metric_log`, `query_log` and `cas_gc_log`, so the boards show it as a live table (`S3: who makes requests`) and take rates from the generic `S3*` events. Per-round GET and HEAD counts come from the `phase_metrics` keys of `PhaseFinish` rows (`*_reads_ahead` plus `*_reads_inline`), DELETE counts from their `DiskS3DeleteObjects`; PUT and LIST requests are not counted per round. The boards read only the keys `cas_gc_log` publishes: the server records more, and an unpublished key reads as absent.
