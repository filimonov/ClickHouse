"""Verdicts and budgets that decide whether a soak or scenario run passed: the fsck settle window, the S13
orphan sweep checks, the S16 GC restart, the process exit code."""
import re
import subprocess
from types import SimpleNamespace

import pytest

from scenarios import run as scenarios_run
from scenarios.cards import s12_s14_faults as s13, s15_s18_shards_lifecycle as s16
from scenarios.framework import cluster_boot, lifecycle, observe
from scenarios.framework.report import FAIL, INCONCLUSIVE, PASS, ScenarioResult, Verdict
from soak import preserve, run


class _Clock:
    def __init__(self):
        self.t = 0.0

    def monotonic(self):
        return self.t

    def sleep(self, s):
        self.t += s


_CLEAN = {"dangling": 0, "exit_code": 0, "reachable": 5, "unreachable": 0}
_DANGLING = dict(_CLEAN, dangling=1, exit_code=1)


@pytest.mark.parametrize("scan_s", [0, 10, 600])
def test_dangling_outlasting_the_settle_window_fails_however_slow_the_scans(monkeypatch, scan_s):
    clock = _Clock()
    monkeypatch.setattr(run, "log", lambda *_: None)

    # The window plus the two scans added to it, and some more.
    dangling_until = 180 + 2 * scan_s + 30

    def scan():
        started = clock.t
        clock.t += scan_s
        return dict(_DANGLING if started < dangling_until else _CLEAN)

    with pytest.raises(run.CheckpointFailure):
        run.wait_for_pool_consistent(scan, stage="s", sleep_fn=clock.sleep, monotonic_fn=clock.monotonic)


def test_slow_scans_do_not_use_up_the_settle_window(monkeypatch):
    clock, reads = _Clock(), iter([_DANGLING, _CLEAN, _CLEAN])
    monkeypatch.setattr(run, "log", lambda *_: None)

    def scan():
        clock.t += run.FSCK_SUMMARY_TIMEOUT_S
        return dict(next(reads))

    f = run.wait_for_pool_consistent(scan, stage="s", sleep_fn=clock.sleep, monotonic_fn=clock.monotonic)
    assert f["dangling"] == 0


def test_each_server_reads_the_disk_config_in_its_own_container(monkeypatch):
    execs = []

    def fake(argv, **kw):
        execs.append(argv[2])
        if argv[2] == "p-ch1-1":
            return subprocess.CompletedProcess(argv, 1, "", "container is not running")
        key = argv[-1].rsplit(".", 1)[1]
        return subprocess.CompletedProcess(argv, 0, "http://s/b" if key == "endpoint" else "", "")

    monkeypatch.setattr(subprocess, "run", fake)
    node2 = SimpleNamespace(container="p-ch2-1", query=lambda sql, **kw: "text")
    assert preserve.read_catalog_text(node2) == "text"
    assert set(execs) == {"p-ch2-1"}


class _Node:
    def __init__(self, container, *, refuses=False, reply=""):
        self.container = container
        self.refuses = refuses
        self.reply = reply
        self.commands = []
        self.queries = []

    def command(self, sql, **kw):
        self.commands.append(sql)
        if self.refuses and sql.startswith("SYSTEM CAS GC"):
            raise RuntimeError("refused")

    def query(self, sql, **kw):
        self.queries.append(sql)
        return self.reply


def _cluster(*nodes):
    return SimpleNamespace(nodes=lambda: nodes, node1=nodes[0])


def test_sweep_traversals_are_counted_since_the_drive_began(monkeypatch):
    """A node that was down must not bring its older traversals back as new ones."""
    asked = []

    def total(cluster, since=None):
        asked.append(since)
        return 3

    monkeypatch.setattr(observe, "gc_orphan_sweep_traversals", total)
    monkeypatch.setattr(s13.gc_mod, "gc_drive_round", lambda *a, **kw: 1)
    monkeypatch.setattr(s13.time, "sleep", lambda s: None)
    ctx = SimpleNamespace(log=lambda *_: None)
    assert s13._traverse_orphan_sweep(ctx, _cluster(_Node("a")), since="T", timeout_s=5) == 3
    assert asked == ["T"]


def test_sweep_traversals_read_published_metrics():
    """A key that the server does not publish reads as zero, so the scenario would never see a traversal."""
    node = _Node("a", reply="2")
    assert observe.gc_orphan_sweep_traversals(_cluster(node), "2026-12-23 00:00:00") == 2
    keys = set(re.findall(r"phase_metrics\['(\w+)'\]", node.queries[-1]))
    assert keys == {"manifest_keys_listed", "orphan_manifests_deleted"}


def _leftover_result(leak):
    result = ScenarioResult(scenario="S13", title="t", priority="P0", seed=1)
    result.observations["residual_classification"] = {"leak": leak}
    result.add(Verdict.check("no unbounded leftovers", "none", "some", False))
    return result


@pytest.mark.parametrize("at_budget_end,after_checkpoint,leak,status", [
    (1, 1, {"_manifests": 2}, INCONCLUSIVE),
    (3, 3, {"_manifests": 2}, FAIL),
    (1, 3, {"_manifests": 2}, FAIL),
    (1, 1, {"_manifests": 2, "blobs": 1}, FAIL),
])
def test_unswept_manifests_fail_once_the_traversals_are_done(monkeypatch, at_budget_end, after_checkpoint,
                                                             leak, status):
    monkeypatch.setattr(observe, "gc_orphan_sweep_traversals", lambda cl, since=None: after_checkpoint)
    result = _leftover_result(leak)
    result.add(s13._sweep_traversal_verdict(at_budget_end))
    s13._excuse_unswept_manifests(result, _cluster(_Node("a")), since="T")
    result.finalize()
    assert result.status == status


def test_short_sweep_budget_alone_is_inconclusive():
    assert s13._sweep_traversal_verdict(2).status == INCONCLUSIVE
    assert s13._sweep_traversal_verdict(3).status == PASS


def test_swept_manifests_are_classified_and_a_lost_delete_is_reported(monkeypatch):
    rows = {"m1": [{"event_type": "ManifestRelease", "status": "Ok"}], "m2": [{"event_type": "BuildStart", "status": "Ok"}]}
    monkeypatch.setattr(observe, "manifest_history", lambda node, ns, mid: rows[mid])
    node = _Node("a", reply="ns\tm1\nns\tm2")
    result = ScenarioResult(scenario="S13", title="t", priority="P0", seed=1)
    s13._record_swept_manifests(SimpleNamespace(), result, _cluster(node), since="T")
    assert "object_key != ''" in node.queries[0] and "event_time >= 'T'" in node.queries[0]
    assert result.observations["sweep_deleted_manifests"]["classes"] == {"removal-folded": 1, "never-referenced": 1}
    assert "ns m1" in result.anomalies[0]


def test_gc_is_restarted_on_every_node_when_one_refuses():
    first, second = _Node("a", refuses=True), _Node("b")
    with pytest.raises(RuntimeError, match="a: refused"):
        s16._start_gc_everywhere(_cluster(first, second), lambda *_: None, raise_on_failure=True)
    assert second.commands == ["SYSTEM CAS GC START ca"]
    # With another exception in flight it only logs.
    s16._start_gc_everywhere(_cluster(first, second), lambda *_: None, raise_on_failure=False)


def test_total_replicas_is_read_again_while_it_is_zero(monkeypatch):
    replies = iter(["0", "2"])
    monkeypatch.setattr(lifecycle.time, "sleep", lambda s: None)
    node = SimpleNamespace(query=lambda sql, **kw: next(replies), container="a")
    assert lifecycle._total_replicas(node, "t", lambda *_: None) == 2


@pytest.mark.parametrize("statuses,code", [
    ([PASS], 0), ([PASS, INCONCLUSIVE], 3), ([INCONCLUSIVE, FAIL], 1),
])
def test_exit_code_of_a_scenario_batch(monkeypatch, statuses, code):
    results = iter(statuses)
    monkeypatch.setattr(scenarios_run.base, "select", lambda name: [SimpleNamespace(name="S")] * len(statuses))
    monkeypatch.setattr(scenarios_run, "run_one", lambda cls, **kw: SimpleNamespace(
        scenario="S", status=next(results), title="t"))
    monkeypatch.setattr(cluster_boot, "predown_dump", lambda *a, **kw: None)
    monkeypatch.setattr(cluster_boot, "archive_server_logs", lambda *a, **kw: None)
    assert scenarios_run.main(["--scenario", "S"]) == code
