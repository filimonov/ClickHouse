"""S52: the server-wide remote write limit paces concurrent `INSERT`s and the mount lease keeps renewing.

`max_remote_write_network_bandwidth_for_server` is set on the first server through a config reload (the same
thing an operator does). Several concurrent `INSERT`s of distinct, fresh, incompressible bodies then share
that limit. Renewals of the mount lease are never paced, so the lease must stay live and keep renewing
through the whole upload.

Hard verdicts: the wall time of the inserts is at least 90 % and at most 200 % of (bytes minus one second of
the limit) over the limit, `bytes` being the size of the committed parts; the mount row of `system.cas_pool_members`
sampled at least every 5 s keeps its epoch and state, its lease renewal number never goes back and advances, and
its expiry stays in the future; no `<Error>` line about a lease in the server log; every `INSERT` commits and
the table equals the oracle; the common end checkpoint.
"""

import re
import subprocess
import threading
import time

from soak.cluster import QueryError

from ..framework.base import Scenario, register
from ..framework.report import Verdict
from . import _common

_TABLE = "s52_t"
_INSERT_SETTINGS = {
    "max_threads": 1, "max_insert_threads": 1, "min_insert_block_size_rows": 2000000,
    "min_insert_block_size_bytes": 4000000000, "max_insert_block_size": 2000000, "max_block_size": 65536,
}
_LOG = "/var/log/clickhouse-server/clickhouse-server.log"
_MOUNT_SQL = ("SELECT server_root_id, writer_epoch, lease_renewal_number, toString(state), "
              "(SELECT toString(state) FROM system.cas_disks WHERE server_root_id = '{root}'), "
              "dateDiff('millisecond', now64(3), lease_expiration_time) "
              "FROM system.cas_pool_members WHERE server_root_id = '{root}'")


def _gen(seed, rows):
    return (f"SELECT number AS k, "
            f"arrayStringConcat(arrayMap(i -> reinterpretAsString(sipHash128(number, {seed}, i)), range(32))) AS a, "
            f"arrayStringConcat(arrayMap(i -> reinterpretAsString(sipHash128(number, {seed}, 100 + i)), range(32))) AS b "
            f"FROM numbers({rows})")


def _checksum(node, source):
    out = node.query(f"SELECT count(), sum(cityHash64(k, a, b)) FROM {source}").strip()
    count, total = out.split("\t")
    return int(count), int(total)


def _code_of(body):
    m = re.search(r"Code: (\d+)", body or "")
    return int(m.group(1)) if m else None


def _set_server_limit(node, bps):
    """Write the limit into the container's config.d and reload; raise unless the server reports it."""
    xml = (f"<clickhouse><max_remote_write_network_bandwidth_for_server>{bps}"
           f"</max_remote_write_network_bandwidth_for_server></clickhouse>")
    subprocess.run(["docker", "exec", "-i", node.container, "sh", "-c",
                    "cat > /etc/clickhouse-server/config.d/zz_limit.xml"],
                   input=xml, text=True, check=True, timeout=30)
    node.command("SYSTEM RELOAD CONFIG")
    deadline = time.monotonic() + 30
    while True:
        got = node.scalar("SELECT value FROM system.server_settings "
                          "WHERE name = 'max_remote_write_network_bandwidth_for_server'")
        if got == str(bps):
            return
        if time.monotonic() > deadline:
            raise RuntimeError(f"server limit is {got}, wanted {bps}")
        time.sleep(1)


class _Insert(threading.Thread):
    def __init__(self, node, sql, query_id, settings, timeout_s):
        super().__init__(daemon=True)
        self.node, self.sql, self.query_id = node, sql, query_id
        self.settings = dict(settings, query_id=query_id)
        self.timeout_s = timeout_s
        self.t_start = self.t_end = None
        self.error = None

    def run(self):
        self.t_start = time.monotonic()
        try:
            self.node.command(self.sql, timeout=self.timeout_s, settings=self.settings)
        except QueryError as e:
            self.error = {"code": _code_of(e.body), "message": (e.body or "").strip()[:500]}
        except Exception as e:
            self.error = {"code": None, "message": f"{type(e).__name__}: {e}"[:500]}
        self.t_end = time.monotonic()


@register
class S52ServerWriteLimit(Scenario):
    name = "S52"
    title = "server-wide write limit with concurrent INSERTs, lease stays live"
    priority = "P0"

    param_table = {
        "dev": {"inserts": 3, "body_mb": 150, "limit_bps": 5000000, "sample_s": 3, "seed": 5200},
    }

    def run(self, ctx, result):
        p = ctx.params
        node = ctx.cluster.node1
        n_ins = int(p["inserts"])
        rows = int(p["body_mb"]) * 1024
        limit = int(p["limit_bps"])
        gens = [_gen(int(p["seed"]) + i, rows) for i in range(n_ins)]

        node.command(
            f"CREATE TABLE {_TABLE} (k UInt64, a String CODEC(NONE), b String CODEC(NONE)) ENGINE = MergeTree "
            f"ORDER BY k SETTINGS storage_policy = 'ca', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0")
        oracles = [_checksum(node, f"({g})") for g in gens]
        expected = (sum(c for c, _ in oracles), sum(s for _, s in oracles) % (1 << 64))

        root_id = "ca_soak_ch" + re.search(r"ch(\d+)-1$", node.container).group(1)
        mount_sql = _MOUNT_SQL.format(root=root_id)
        baseline = node.query(mount_sql).strip().splitlines()
        result.observations["mount_rows_before"] = baseline
        if len(baseline) != 1:
            result.add(Verdict.inconclusive(f"one mount row of {root_id} before the upload", "1 row",
                                            f"{len(baseline)} rows: {baseline}"))
            return
        base = baseline[0].split("\t")

        log_offset = int(subprocess.run(["docker", "exec", node.container, "sh", "-c", f"wc -l < {_LOG}"],
                                        capture_output=True, text=True, timeout=60).stdout.strip() or 0)
        _set_server_limit(node, limit)
        samples = []
        stop = threading.Event()

        def _sampler():
            while not stop.is_set():
                try:
                    rows_ = node.query(mount_sql).strip().splitlines()
                    samples.append((time.monotonic(), rows_))
                except Exception as e:
                    samples.append((time.monotonic(), [f"ERROR {e}"[:200]]))
                stop.wait(float(p["sample_s"]))

        smp = threading.Thread(target=_sampler, daemon=True)
        inserts = [_Insert(node, f"INSERT INTO {_TABLE} {g}", f"s52_ins_{i}", dict(_INSERT_SETTINGS), 1500)
                   for i, g in enumerate(gens)]
        throttled0 = int(node.scalar("SELECT value FROM system.events WHERE event = 'RemoteWriteThrottlerBytes'")
                         or 0)
        smp.start()
        t0 = time.monotonic()
        for i in inserts:
            i.start()
        for i in inserts:
            i.join(1500)
        wall = max((i.t_end or time.monotonic()) for i in inserts) - t0
        stop.set()
        smp.join(30)
        _set_server_limit(node, 0)
        node.command("SYSTEM FLUSH LOGS")
        throttled = int(node.scalar("SELECT value FROM system.events WHERE event = 'RemoteWriteThrottlerBytes'")
                        or 0) - throttled0

        errors = [i.error for i in inserts if i.error]
        result.add(Verdict.check("every INSERT commits", "no error", str(errors), not errors))
        part_bytes = int(node.scalar(f"SELECT sum(bytes_on_disk) FROM system.parts WHERE database = currentDatabase() "
                                     f"AND table = '{_TABLE}' AND active"))
        expected_s = (part_bytes - limit) / limit
        result.observations.update({
            "limit_bps": limit, "part_bytes": part_bytes, "throttler_bytes_delta": throttled,
            "wall_s": round(wall, 1), "expected_s": round(expected_s, 1)})
        result.add(Verdict.check(
            "wall time is at least 90 % of (bytes - one second of the limit) / limit",
            f">= {0.9 * expected_s:.0f} s", f"{wall:.1f} s", wall >= 0.9 * expected_s,
            f"{part_bytes} bytes at {limit} B/s; throttler counted {throttled} B"))
        result.add(Verdict.check("wall time is at most twice that", f"<= {2 * expected_s:.0f} s", f"{wall:.1f} s",
                                 wall <= 2 * expected_s))

        # Lease: epoch and state stay, sequence advances, expiry stays ahead.
        problems = []
        seqs = []
        ttl_min = None
        for _, rows_ in samples:
            if len(rows_) != 1 or rows_[0].startswith("ERROR"):
                problems.append(f"sample {rows_}")
                continue
            f = rows_[0].split("\t")
            if f[1] != base[1] or f[3] != base[3] or f[4] != base[4]:
                problems.append(f"epoch/slot state/disk state changed: {f} vs {base}")
            seqs.append(int(f[2]))
            ttl = int(f[5])
            ttl_min = ttl if ttl_min is None else min(ttl_min, ttl)
            if ttl <= 0:
                problems.append(f"expired: {f}")
        monotone = all(b >= a for a, b in zip(seqs, seqs[1:]))
        advanced = bool(seqs) and seqs[-1] > seqs[0]
        gaps = [round(b[0] - a[0], 1) for a, b in zip(samples, samples[1:])]
        result.observations.update({
            "mount_samples": len(samples), "renewal_sequence_first_last": [seqs[0], seqs[-1]] if seqs else None,
            "min_ttl_ms": ttl_min, "max_sample_gap_s": max(gaps) if gaps else None, "mount_row_before": base})
        result.add(Verdict.check("mount row sampled at least every 5 s", "<= 5 s between samples",
                                 f"max gap {max(gaps) if gaps else 'n/a'} s over {len(samples)} samples",
                                 bool(gaps) and max(gaps) <= 5.0))
        result.add(Verdict.check("mount stays live: same epoch and state, expiry ahead", "no deviation",
                                 f"{problems[:3] or 'none'}; min time to expiry {ttl_min} ms", not problems))
        result.add(Verdict.check("renewal sequence never goes back and advances", "non-decreasing, last > first",
                                 f"{seqs[:1]}..{seqs[-1:]}", monotone and advanced))
        p_log = subprocess.run(["docker", "exec", node.container, "sh", "-c",
                                f"tail -n +{log_offset + 1} {_LOG} | grep -a '<Error>' | grep -a -i lease; true"],
                               capture_output=True, text=True, timeout=120)
        lease_errors = [l for l in p_log.stdout.splitlines() if l.strip()]
        ctx.write_text("lease_error_lines.txt", "\n".join(lease_errors))
        result.add(Verdict.check("no <Error> line about a lease in the server log", "0", str(len(lease_errors)),
                                 not lease_errors, lease_errors[0][:300] if lease_errors else ""))

        got = _checksum(node, _TABLE)
        result.add(Verdict.check("the table equals the oracle of all INSERTs", str(expected), str(got), got == expected))
        check = node.query(f"CHECK TABLE {_TABLE}", settings={"check_query_single_value_result": 1}).strip()
        result.add(Verdict.check("CHECK TABLE", "1", check, check == "1"))

        _common.standard_end(ctx, result, [], table_filter="table LIKE 's52_%'", optimize=False)
