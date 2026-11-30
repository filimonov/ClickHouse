#!/usr/bin/env python3
"""Generate the compose file and per-node configs of the upload-stop stand.

    gen_stand.py --workdir DIR [--project NAME] [--port-base N]

Writes `conf/`, `logs/` and `compose.yml` under DIR. Nothing under the repository is written.
"""
import argparse
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
CA = Path(__file__).resolve().parents[2]
CFG = CA / "configs"
DEFAULT_PORT_BASE = 27700
BASE = {1: "storage_conf_ch1.xml", 2: "storage_conf_ch2.xml", 3: "storage_conf_10replicas_ch3.xml"}

EXTRA = """<clickhouse>
    <remote_servers>
        <scn>
            <shard><replica><host>ch1</host><port>9000</port></replica></shard>
            <shard><replica><host>ch2</host><port>9000</port></replica></shard>
            <shard><replica><host>ch3</host><port>9000</port></replica></shard>
        </scn>
    </remote_servers>
    <storage_configuration>
        <disks>
            <local1>
                <type>local</type>
                <path>/var/lib/clickhouse/local_disks/local1/</path>
            </local1>
        </disks>
        <policies>
            <!-- S57: a hot local volume and the CAS volume. The expired-TTL move is not done at INSERT time
                 (`perform_ttl_move_on_insert` is a setting of the target volume), so the part lands on
                 `local1` and the background mover carries it over. -->
            <pol_move>
                <volumes>
                    <hot><disk>local1</disk></hot>
                    <cold>
                        <disk>ca</disk>
                        <perform_ttl_move_on_insert>0</perform_ttl_move_on_insert>
                    </cold>
                </volumes>
                <move_factor>0</move_factor>
            </pol_move>
            <!-- S58: the sending replica of a fetch lives on a plain local disk, so the CAS replica
                 receives the part by bytes. -->
            <pol_local>
                <volumes><main><disk>local1</disk></main></volumes>
            </pol_local>
        </policies>
    </storage_configuration>
    <blob_storage_log>
        <database>system</database>
        <table>blob_storage_log</table>
        <flush_interval_milliseconds>2000</flush_interval_milliseconds>
    </blob_storage_log>
    <metric_log>
        <database>system</database>
        <table>metric_log</table>
        <flush_interval_milliseconds>2000</flush_interval_milliseconds>
        <collect_interval_milliseconds>1000</collect_interval_milliseconds>
    </metric_log>
</clickhouse>
"""


def generate(work, project, port_base, link=False):
    port = {n: port_base + 10 * n + 1 for n in (1, 2, 3)}
    conf = work / "conf"
    conf.mkdir(parents=True, exist_ok=True)
    (conf / "zz_extra.xml").write_text(EXTRA)
    for n, base in BASE.items():
        text = (CFG / base).read_text()
        for staging in ("local", "s3"):
            out = text
            if staging == "s3":
                out, k = re.subn(r"(</expect_continue_min_bytes>)",
                                 r"\1\n                <cas_staging_backend>s3</cas_staging_backend>", out)
                assert k == 1, (base, k)
            if link and n == 1:
                out = out.replace("rustfs1:11121", "s3throttle:11121")
            (conf / f"storage_conf_ch{n}_{staging}.xml").write_text(out)
    for n in (1, 2, 3):
        (work / "logs" / f"ch{n}").mkdir(parents=True, exist_ok=True)

    lines = [f"name: {project}", "services:",
             "  rustfs1:", "    image: rustfs/rustfs:1.0.6", "    command: server --address 0.0.0.0:11121",
             f"    env_file: {CFG}/rustfs.env", "    expose: ['11121']",
             "    ulimits: {nofile: {soft: 262144, hard: 262144}}",
             "  createbucket:", "    image: minio/mc:RELEASE.2025-04-16T18-13-26Z",
             "    depends_on: [rustfs1]",
             "    entrypoint: >",
             "      /bin/sh -c \"until /usr/bin/mc alias set carustfs http://rustfs1:11121 clickhouse clickhouse; do sleep 1; done;",
             "      /usr/bin/mc mb --ignore-existing carustfs/test;",
             "      until /usr/bin/mc ls carustfs/test >/dev/null 2>&1; do sleep 1; done; echo bucket ready;\"",
             "  keeper1:", "    image: clickhouse/clickhouse-server:25.8",
             "    entrypoint: [\"/usr/bin/clickhouse\", \"keeper\", \"--config-file\", \"/etc/clickhouse-keeper/keeper.xml\"]",
             "    volumes:", "      - ${CA_SOAK_CLICKHOUSE_BINARY}:/usr/bin/clickhouse:ro",
             f"      - {CFG}/keeper.xml:/etc/clickhouse-keeper/keeper.xml:ro",
             "    expose: ['9181']"]
    if link:
        # A shaped uplink between ch1 and the object store: one shared token bucket on the upload direction.
        # Rate 0 passes bytes through. Control: GET http://127.0.0.1:<port_base+75>/rate?bps=N and /stats.
        lines += ["  s3throttle:", "    image: python:3.12-slim",
                  "    command: [\"python3\", \"-u\", \"/app/throttle_proxy.py\"]",
                  "    environment: {UPSTREAM: 'rustfs1:11121', LISTEN_PORT: '11121', CTL_PORT: '8475', RATE_BPS: '0'}",
                  f"    volumes: ['{HERE}/throttle_proxy.py:/app/throttle_proxy.py:ro']",
                  "    depends_on: [rustfs1]", "    expose: ['11121']",
                  f"    ports: ['127.0.0.1:{port_base + 75}:8475']"]
    for n in (1, 2, 3):
        macros = CFG / f"macros_node{n}.xml"
        prev = "keeper1" if n == 1 else f"ch{n-1}"
        lines += [
            f"  ch{n}:", "    image: clickhouse/clickhouse-server:25.8",
            "    environment: {CLICKHOUSE_SKIP_USER_SETUP: '1'}",
            "    depends_on:",
            "      keeper1: {condition: service_started}",
            "      createbucket: {condition: service_completed_successfully}",
        ]
        if link and n == 1:
            lines.append("      s3throttle: {condition: service_started}")
        if n > 1:
            lines.append(f"      {prev}: {{condition: service_healthy}}")
        lines += [
            "    mem_limit: 12g",
            "    volumes:",
            "      - ${CA_SOAK_CLICKHOUSE_BINARY}:/usr/bin/clickhouse:ro",
            f"      - {conf}/storage_conf_ch{n}_${{SCN_STAGING:-local}}.xml:/etc/clickhouse-server/config.d/storage_conf.xml:ro",
            f"      - {conf}/zz_extra.xml:/etc/clickhouse-server/config.d/zz_extra.xml:ro",
            f"      - {CFG}/fsck_only_ca.xml:/etc/clickhouse-server/fsck-only.xml:ro",
            f"      - {CFG}/keeper_client.xml:/etc/clickhouse-server/config.d/keeper_client.xml:ro",
            f"      - {macros}:/etc/clickhouse-server/config.d/macros.xml:ro",
            f"      - {CFG}/memory.xml:/etc/clickhouse-server/config.d/memory.xml:ro",
            f"      - {CFG}/ca_gc_log.xml:/etc/clickhouse-server/config.d/ca_gc_log.xml:ro",
            f"      - {CFG}/ca_event_log.xml:/etc/clickhouse-server/config.d/ca_event_log.xml:ro",
            f"      - {CFG}/ca_server_settings.xml:/etc/clickhouse-server/config.d/ca_server_settings.xml:ro",
            f"      - {work}/logs/ch{n}:/var/log/clickhouse-server",
            "    ports:", f"      - \"127.0.0.1:{port[n]}:8123\"",
            "    healthcheck:",
            "      test: [\"CMD\", \"wget\", \"--spider\", \"-q\", \"http://localhost:8123/ping\"]",
            "      interval: 2s", "      timeout: 3s", "      retries: 45", "      start_period: 5s",
        ]
    (work / "compose.yml").write_text("\n".join(lines) + "\n")
    print("generated", work / "compose.yml")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--workdir", required=True, type=Path)
    ap.add_argument("--project", default="cas-upload-stop")
    ap.add_argument("--port-base", type=int, default=DEFAULT_PORT_BASE,
                    help="server N listens on HTTP port base+10N+1")
    ap.add_argument("--link", action="store_true", help="put a rate-controlled proxy between ch1 and the object store")
    a = ap.parse_args()
    generate(a.workdir.resolve(), a.project, a.port_base, a.link)


if __name__ == "__main__":
    sys.exit(main())
