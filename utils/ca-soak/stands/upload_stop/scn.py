#!/usr/bin/env python3
"""Run one scenario card of the CAS suite on the upload-stop stand.

    scn.py S49 --workdir DIR [--binary <clickhouse>] [--project NAME] [--staging local|s3]
               [--nodes 2|3] [--param k=v ...] [--keep]

Brings the stand up fresh (own compose project only), runs the card through the suite's `run_one` with
the endpoints of this stand exported, archives the server logs, tears the stand down (`down -v`).
Everything the run writes (compose file, configs, logs, run directories, history) goes under `--workdir`.
The binary comes from `--binary` or `CA_SOAK_CLICKHOUSE_BINARY`.
"""
import argparse
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import gen_stand

HERE = Path(__file__).resolve().parent
CA = HERE.parents[1]
# Set in main() from the command line.
WORK = None
OUT = None
PROJECT = None
PORT = {}


def compose(*args, check=True, timeout=900):
    argv = ["docker", "compose", "-p", PROJECT, "-f", str(WORK / "compose.yml"), *args]
    print("$", " ".join(argv), flush=True)
    return subprocess.run(argv, cwd=str(WORK), check=check, timeout=timeout)


def ping(n):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{PORT[n]}/ping", timeout=3) as r:
            return r.status == 200
    except Exception:
        return False


def clear_logs(nodes):
    """Move the previous run's log dirs aside (the container chowns them, so they cannot be emptied)."""
    old = WORK / "logs" / f"old_{time.strftime('%Y%m%dT%H%M%S', time.gmtime())}"
    for n in range(1, 4):
        d = WORK / "logs" / f"ch{n}"
        if d.exists():
            old.mkdir(parents=True, exist_ok=True)
            d.rename(old / f"ch{n}")
        d.mkdir(parents=True, exist_ok=True)
        d.chmod(0o777)


def archive_logs(tag, nodes):
    OUT.mkdir(exist_ok=True)
    for n in range(1, nodes + 1):
        dst = OUT / f"{tag}_ch{n}_logs.tgz"
        try:
            with open(dst, "wb") as fh:
                subprocess.run(["docker", "exec", f"{PROJECT}-ch{n}-1", "tar", "czf", "-", "-C",
                                "/var/log/clickhouse-server", "."], stdout=fh,
                               stderr=subprocess.DEVNULL, timeout=180)
        except Exception as e:
            print("archive", n, e)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario")
    ap.add_argument("--workdir", required=True, type=Path, help="scratch directory for everything the run writes")
    ap.add_argument("--binary", default=os.environ.get("CA_SOAK_CLICKHOUSE_BINARY"),
                    help="server binary (default: $CA_SOAK_CLICKHOUSE_BINARY)")
    ap.add_argument("--project", default="cas-upload-stop", help="docker compose project name")
    ap.add_argument("--port-base", type=int, default=gen_stand.DEFAULT_PORT_BASE)
    ap.add_argument("--staging", default="local", choices=("local", "s3"))
    ap.add_argument("--nodes", type=int, default=0, help="servers to start (default: 3 for S53, else 2)")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--scale", default="dev")
    ap.add_argument("--duration", default="15m")
    ap.add_argument("--param", action="append", default=[])
    ap.add_argument("--link", action="store_true",
                    help="shaped uplink: a rate-controlled proxy between ch1 and the object store; the card "
                         "gets its control address in SCN_LINK_CTL (needed by S58)")
    ap.add_argument("--keep", action="store_true")
    a = ap.parse_args()
    if not a.binary:
        ap.error("--binary or CA_SOAK_CLICKHOUSE_BINARY is required")
    global WORK, OUT, PROJECT, PORT
    WORK = a.workdir.resolve()
    OUT = WORK / "out"
    PROJECT = a.project
    PORT = {n: a.port_base + 10 * n + 1 for n in (1, 2, 3)}
    nodes = a.nodes or (3 if a.scenario.upper() == "S53" else 2)

    os.environ["CA_SOAK_CLICKHOUSE_BINARY"] = a.binary
    os.environ["SCN_STAGING"] = a.staging
    os.environ["SCN_BINARY"] = a.binary
    os.environ["CA_SOAK_NODE_COUNT"] = str(nodes)
    for i in range(1, 4):
        os.environ[f"CA_SOAK_NODE{i}_HOST"] = "127.0.0.1"
        os.environ[f"CA_SOAK_NODE{i}_PORT"] = str(PORT[i])
        os.environ[f"CA_SOAK_NODE{i}_CONTAINER"] = f"{PROJECT}-ch{i}-1"
    os.environ["CA_SOAK_RUSTFS_CONTAINER"] = f"{PROJECT}-rustfs1-1"
    os.environ["CA_SOAK_FSCK_CONTAINER"] = f"{PROJECT}-ch1-1"
    os.environ["CA_SOAK_CH_CONTAINERS"] = ",".join(f"{PROJECT}-ch{i}-1" for i in range(1, nodes + 1))
    os.environ["COMPOSE_PROJECT_NAME"] = PROJECT

    if a.link:
        os.environ["SCN_LINK_CTL"] = f"127.0.0.1:{a.port_base + 75}"
    gen_stand.generate(WORK, PROJECT, a.port_base, a.link)
    compose("down", "-v", "--remove-orphans", check=False)
    clear_logs(nodes)
    tag = f"{a.scenario}_{a.staging}_{time.strftime('%Y%m%dT%H%M%S', time.gmtime())}"
    rc = 1
    try:
        compose("up", "-d", *[f"ch{i}" for i in range(1, nodes + 1)], timeout=900)
        deadline = time.time() + 300
        while time.time() < deadline and not all(ping(i) for i in range(1, nodes + 1)):
            time.sleep(3)
        if not all(ping(i) for i in range(1, nodes + 1)):
            raise SystemExit("stand did not become healthy")

        os.chdir(CA)
        sys.path.insert(0, str(CA))
        from scenarios.framework import cluster_boot, history
        from scenarios.framework import base, runctx
        from scenarios.framework.report import exit_code
        cluster_boot._VARIANT_NODES["scn3"] = 3

        def _no_compose(*args, **kw):
            raise RuntimeError("the suite's own compose bring-up is disabled: the stand belongs to scn.py")
        cluster_boot.reset_cluster = _no_compose
        cluster_boot.ensure_up = lambda variant=None, **kw: cluster_boot.wait_healthy(
            variant=variant, timeout_s=60, log_fn=print)
        runctx.RUNS_DIR = WORK / "runs"
        history.RUN_HISTORY = OUT / "RUN_HISTORY.md"
        history.BACKLOG = OUT / "BACKLOG.md"
        OUT.mkdir(exist_ok=True)
        import scenarios.run as runmod

        overrides = dict(kv.split("=", 1) for kv in a.param if "=" in kv)
        cls = base.get(a.scenario)
        if cls is None:
            raise SystemExit(f"unknown scenario {a.scenario}")
        res = runmod.run_one(cls, seed=a.seed, duration_s=runmod.parse_duration(a.duration), scale=a.scale,
                             overrides=overrides, no_reset=True, variant_override=None, log=print)
        print(f"RESULT {res.scenario} {res.status.upper()}")
        rc = exit_code([res.status])
    finally:
        archive_logs(tag, nodes)
        if not a.keep:
            compose("down", "-v", "--remove-orphans", check=False)
    return rc


if __name__ == "__main__":
    sys.exit(main())
