"""The soak harness diagnostics: settle budgets, failure causes, GC bounds, container names, dump windows
and manifest forensics."""
import socket
import subprocess
import urllib.error
from types import SimpleNamespace

import pytest

from scenarios.cards import s40_insert_dedup_outage as s40
from scenarios.framework import assertions, cluster_boot, observe
from scenarios.framework.report import Verdict, ScenarioResult, INCONCLUSIVE, FAIL
from soak import checker, pool, preserve, run
from soak.cluster import Node, describe_transport_error


class _Clock:
    def __init__(self):
        self.t = 0.0

    def monotonic(self):
        return self.t

    def sleep(self, s):
        self.t += s


_CLEAN = {"dangling": 0, "exit_code": 0, "reachable": 5, "unreachable": 0}


def test_flap_warning_names_the_stage_and_no_fault_window(monkeypatch):
    clock, logged = _Clock(), []
    monkeypatch.setattr(run, "log", logged.append)
    reads = iter([_CLEAN] + [dict(_CLEAN, dangling=4)] * 20)
    run.wait_for_pool_consistent(lambda: next(reads), stage="GC checkpoint entry gate", timeout_s=10,
                                 sleep_fn=clock.sleep, monotonic_fn=clock.monotonic)
    (line,) = logged
    assert "GC checkpoint entry gate:" in line
    assert "fault" not in line and "post-restart" not in line


def test_pool_size_names_a_subprocess_timeout(monkeypatch, capsys):
    def timeout(*a, **kw):
        raise subprocess.TimeoutExpired("docker", 35)
    monkeypatch.setattr(subprocess, "run", timeout)
    assert pool.pool_size() == (None, None)
    assert "`docker exec` timed out after 35s" in capsys.readouterr().err


def test_pool_size_names_empty_stdout(monkeypatch, capsys):
    monkeypatch.setattr(subprocess, "run",
                        lambda *a, **kw: SimpleNamespace(returncode=124, stdout="", stderr=""))
    assert pool.pool_size() == (None, None)
    assert "empty stdout (returncode=124" in capsys.readouterr().err


def test_refused_port_names_replica_errno_and_operation():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    with pytest.raises(urllib.error.URLError) as ei:
        Node("127.0.0.1", port).query("SELECT\n    count() FROM ca_stress")
    text = describe_transport_error(ei.value)
    assert f"replica=127.0.0.1:{port}" in text
    assert "errno=ECONNREFUSED(" in text
    assert "operation='SELECT count() FROM ca_stress'" in text


def test_transport_description_without_a_request():
    assert describe_transport_error(TimeoutError("timed out")).startswith(
        "replica=unknown errno=none operation='unknown' TimeoutError")


def test_fixpoint_bound_scales_with_round_duration_and_sanitizer():
    release = checker.fixpoint_timeout_s(100, gc_interval_s=10)
    assert release == 300
    slow = checker.fixpoint_timeout_s(100, gc_interval_s=10, round_s=427)
    assert slow == 5 * 2 * 437
    assert checker.fixpoint_timeout_s(100, gc_interval_s=10, round_s=427, multiplier=3) == 3 * slow
    assert checker.fixpoint_timeout_s(100, gc_interval_s=10, multiplier=3) == 900
    # The measured part stops at its limit; the backlog-only bound is never reduced.
    assert checker.fixpoint_timeout_s(3517, gc_interval_s=10, round_s=427) == 7200
    assert checker.fixpoint_timeout_s(100_000, gc_interval_s=10, round_s=1) == 100_000


@pytest.mark.parametrize("value", ["0", "0.5", "nan", "fast"])
def test_bad_sanitizer_multiplier_raises(monkeypatch, value):
    monkeypatch.setenv(checker.SANITIZER_MULTIPLIER_ENV, value)
    with pytest.raises(ValueError):
        checker.sanitizer_multiplier()


class _LogNode:
    container = "ch1"

    def __init__(self, out=""):
        self.out, self.queries = out, []

    def command(self, sql, **kw):
        pass

    def query(self, sql, **kw):
        self.queries.append(sql)
        return self.out


def test_median_round_duration_is_pooled_over_nodes():
    nodes = [_LogNode("2000000\n4000000"), _LogNode("9000000"), _LogNode("")]
    assert checker.median_gc_round_s(SimpleNamespace(nodes=lambda: nodes)) == 4.0
    assert "status = 'Ok'" in nodes[0].queries[0] and "cas_gc_log" in nodes[0].queries[0]
    assert checker.median_gc_round_s(SimpleNamespace(nodes=lambda: [_LogNode("")])) is None


def test_fixpoint_drive_uses_and_logs_the_measured_bound(monkeypatch):
    monkeypatch.setenv(checker.SANITIZER_MULTIPLIER_ENV, "2")
    seen, logged = {}, []

    def poll(fn, *, timeout_s, **kw):
        seen["timeout_s"] = timeout_s
        return 0

    monkeypatch.setattr(checker, "poll_unreachable_to_stable", poll)
    checker.drive_gc_to_fixpoint(SimpleNamespace(gc_interval_s=10), lambda: 100, round_seconds_fn=lambda: 90,
                                 log_fn=logged.append)
    assert seen["timeout_s"] == 2 * 5 * 2 * 100
    assert "median_round_s=90" in logged[0] and "sanitizer_multiplier=2" in logged[0]


def test_container_names_are_read_at_call_time(monkeypatch):
    monkeypatch.setenv("CA_SOAK_CH_CONTAINERS", "other-ch1-1")
    monkeypatch.setenv("CA_SOAK_RUSTFS_CONTAINER", "other-rustfs1-1")
    monkeypatch.setattr(observe, "container_sample", lambda c: c)
    assert observe.container_samples() == ["other-ch1-1"]
    assert observe.rustfs_container() == "other-rustfs1-1"
    assert not hasattr(observe, "RUSTFS_CONTAINER")


def test_predown_dump_passes_window_and_nodes(monkeypatch):
    calls = []
    monkeypatch.setattr(cluster_boot, "_run", lambda argv, **kw: calls.append((argv, kw.get("env"))) or 0)
    cluster_boot.predown_dump("x", from_ts="2026-01-01 00:00:00", to_ts="2026-01-01 00:01:00",
                              nodes="ch1:8123", log_fn=lambda *_: None)
    cluster_boot.predown_dump("y", log_fn=lambda *_: None)
    assert calls[0][0][1:] == ["x", "--from", "2026-01-01 00:00:00", "--to", "2026-01-01 00:01:00"]
    assert calls[0][1] == {"PREDOWN_NODES": "ch1:8123"}
    assert calls[1][0][1:] == ["y"] and calls[1][1] is None


@pytest.mark.parametrize("verdicts,expected", [(["pass"], INCONCLUSIVE), (["fail", "pass"], FAIL)])
def test_a_skipped_required_step_downgrades_a_pass(verdicts, expected):
    result = ScenarioResult(scenario="S99", title="t", priority="P0", seed=1)
    for status in verdicts:
        result.add(Verdict("v", "e", "o", status))
    result.add_inconclusive = True
    result.finalize()
    assert result.status == expected
    result.finalize("pass")
    assert result.status == INCONCLUSIVE


def test_s40_waits_until_both_replicas_are_active(monkeypatch):
    states = iter(["2\t1", "2\t2"])
    monkeypatch.setattr(s40.time, "sleep", lambda s: None)
    s40._wait_for_replicas(SimpleNamespace(query=lambda q: next(states)), 2)
    assert next(states, None) is None
    with pytest.raises(RuntimeError, match="expected 2"):
        s40._wait_for_replicas(SimpleNamespace(query=lambda q: "1\t1"), 2, timeout_s=0)


_MANIFEST = ("soak_pool/cas/manifests/ca_soak_ch1/store/46f/46fa@cas@/"
             "0000000000000001-0000000000000b20/000001.zst")


def test_manifest_key_parses_to_the_log_manifest_id():
    assert observe.parse_manifest_key(_MANIFEST) == {
        "namespace": "ca_soak_ch1/store/46f/46fa@cas@", "manifest_id": "1:2848:1"}
    assert observe.parse_manifest_key("soak_pool/cas/blobs/ab/abcd") is None


@pytest.mark.parametrize("events,expected", [
    ([], "no-history"),
    ([("BuildStart", "Ok"), ("ManifestWrite", "Ok"), ("PrecommitRemove", "Skipped"), ("BuildAbort", "Ok")],
     "never-referenced"),
    ([("ManifestWrite", "Ok"), ("PrecommitAdd", "Ok")], "referenced"),
    ([("PrecommitAdd", "Ok"), ("ManifestActivate", "Ok"), ("ManifestRelease", "Ok")], "removal-folded"),
])
def test_manifest_history_classes(events, expected):
    rows = [{"event_type": e, "status": s} for e, s in events]
    assert observe.classify_manifest_history(rows) == expected


def test_forensics_lists_the_build_events_of_an_unreachable_manifest(tmp_path):
    def row(event, manifest_id=""):
        return "\t".join(["t", event, "Ok", "", "ns", "r", manifest_id, "b1", "", ""])

    node = _LogNode("\n".join([row("BuildStart"), row("ManifestWrite", "1:2848:1"), row("BuildAbort")]))
    cluster = SimpleNamespace(nodes=lambda: [node])
    ctx = SimpleNamespace(subdir=lambda name: tmp_path)
    detail = {"detail": [{"class": "unreachable", "key": _MANIFEST, "size": 1}]}
    summary = observe.dump_object_forensics(ctx, cluster, detail)
    assert summary["manifest_classes"] == {"never-referenced": 1}
    assert "manifest_id = '1:2848:1'" in node.queries[0] and "build_id IN" in node.queries[0]
    text = (tmp_path / "object_lifetimes.json").read_text()
    assert all(e in text for e in ("BuildStart", "ManifestWrite", "BuildAbort"))

    result = ScenarioResult(scenario="S99", title="t", priority="P0", seed=1)
    result.observations["forensics"] = summary
    assertions.assert_no_leftovers(result, {"unreachable": 1, "dangling": 0}, fsck_detail_res=detail)
    assert "never-referenced" in result.verdicts[0].note


def test_catalog_is_read_with_the_stand_disk_endpoint(monkeypatch):
    config = {"endpoint": "https://store/bucket/pool/", "access_key_id": "", "secret_access_key": ""}
    asked = []

    def value(container, key):
        asked.append(container)
        return config[key]

    monkeypatch.setattr(preserve, "disk_config_value", value)
    node = _LogNode("text")
    node.container = "p-ch2-1"
    assert preserve.read_catalog_text(node) == "text"
    assert "s3('https://store/bucket/pool/cas/ref_catalog', 'RawBLOB')" in node.queries[0]
    assert "s3_allow_server_credentials_in_user_queries = 1" in node.queries[0]

    config.update(access_key_id="user", secret_access_key="hunter2")
    preserve.read_catalog_text(node)
    assert "'user', 'hunter2', 'RawBLOB'" in node.queries[1] and "SETTINGS" not in node.queries[1]

    def fail(sql, **kw):
        raise RuntimeError(sql)

    with pytest.raises(RuntimeError) as ei:
        preserve.read_catalog_text(SimpleNamespace(query=fail, container="p-ch2-1"))
    assert "hunter2" not in str(ei.value)
    assert set(asked) == {"p-ch2-1"}
