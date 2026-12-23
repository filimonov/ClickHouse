"""S43 creates its table as a plain MergeTree on one node, so it must declare no table to the
end-of-card quiescence; the framework stays strict for tables a card does declare.

Run: cd utils/ca-soak && python3 -m pytest scenarios/tests/test_s43_end_declares_no_table.py -q
"""

import ast
import inspect
from types import SimpleNamespace

import pytest

from scenarios.cards import _common
from scenarios.cards import s43_same_uuid_recreation as s43
from scenarios.framework import lifecycle, sql
from scenarios.framework.report import ScenarioResult
from soak.cluster import QueryError

_TABLE = "w3_recreated"


class _Node:
    def __init__(self, container, fail_sync=None, engine="ReplicatedMergeTree", missing=False,
                 total_replicas=2, fail_query=None):
        self.container = container
        self.sent = []
        self._fail_sync = fail_sync
        self._engine = engine
        self._missing = missing
        self._total_replicas = total_replicas
        self._fail_query = fail_query

    def __repr__(self):
        return self.container

    def command(self, query, **kwargs):
        self.sent.append(query)
        if self._fail_sync is not None and query.startswith("SYSTEM SYNC REPLICA"):
            raise self._fail_sync(self, query)
        return ""

    def scalar(self, query, **kwargs):
        if "system.cas_disks" in query:
            return "closed(forgotten)"
        return "0"

    def query(self, query, **kwargs):
        if self._fail_query is not None:
            raise self._fail_query(self, query)
        if "total_replicas" in query:
            return str(self._total_replicas)
        if "system.tables" in query:
            declared = query.split("name IN (")[1].split(")")[0].replace("'", "").split(", ")
            return "" if self._missing else "\n".join(f"{name}\t{self._engine}" for name in declared)
        return "0"


class _Cluster:
    def __init__(self, node1=None, node2=None):
        self.node1 = node1 or _Node("ch1")
        self.node2 = node2 or _Node("ch2")

    def nodes(self):
        return [self.node1, self.node2]


class _Body:
    def read(self):
        return b"donor"


class _S3:
    def get_object(self, **kwargs):
        return {"Body": _Body()}


def _query_error(code, text):
    return lambda node, query: QueryError(node, 404, f"Code: {code}. {text}", query)


@pytest.fixture
def card(monkeypatch):
    """Runs S43 against fakes; returns (declared tables recorder, cluster, result)."""
    declared = []
    monkeypatch.setattr(_common, "standard_end",
                        lambda ctx, result, tables, *a, **kw: declared.append(list(tables)))
    monkeypatch.setattr(s43, "_s3_client", lambda: _S3())
    monkeypatch.setattr(sql, "insert_random", lambda *a, **kw: None)
    cl = _Cluster()
    ctx = SimpleNamespace(cluster=cl, log=lambda *a, **kw: None,
                          params={"rows": 1, "payload_bytes": 1, "heal_timeout_s": 1})
    result = ScenarioResult(scenario="S43", title="t", priority="P0", seed=1)

    def run():
        s43.S43().run(ctx, result)
        return declared

    return run, cl


def test_life_id_exit_declares_no_table(card, monkeypatch):
    run, _ = card
    monkeypatch.setattr(s43, "_discover_single_life_id", lambda s3: None)
    assert run() == [[]]


def test_no_ref_log_exit_declares_no_table(card, monkeypatch):
    run, _ = card
    monkeypatch.setattr(s43, "_discover_single_life_id", lambda s3: "a" * 32)
    monkeypatch.setattr(s43, "_list_keys", lambda s3, prefix: [])
    assert run() == [[]]


def test_exit_after_drop_declares_no_table(card, monkeypatch):
    run, cl = card
    monkeypatch.setattr(s43, "_discover_single_life_id", lambda s3: "a" * 32)
    monkeypatch.setattr(s43, "_list_keys", lambda s3, prefix: [prefix + "k"])
    declared = run()
    assert f"DROP TABLE {_TABLE} SYNC" in cl.node1.sent
    assert declared == [[]]


def test_s43_has_one_standard_end_call_and_it_declares_nothing():
    tree = ast.parse(inspect.getsource(s43))

    def standard_end_calls(node):
        return [c for c in ast.walk(node)
                if isinstance(c, ast.Call) and isinstance(c.func, ast.Attribute)
                and c.func.attr == "standard_end"]

    funcs = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            funcs.setdefault(node.name, node)
    assert "_end" in funcs
    calls = standard_end_calls(tree)
    assert len(calls) == 1
    assert calls[0] in standard_end_calls(funcs["_end"])
    third = calls[0].args[2]
    assert isinstance(third, ast.List) and third.elts == []
    assert standard_end_calls(funcs["run"]) == []


def _quiet_cluster(monkeypatch):
    monkeypatch.setattr(lifecycle, "_cluster_counts",
                        lambda *a, **kw: {"repl": 0, "mut": 0, "merges": 0, "errored": 0, "backlog": 0})
    monkeypatch.setattr(lifecycle.time, "sleep", lambda s: None)


def test_quiesce_table_on_no_node_raises():
    cl = _Cluster(node1=_Node("ch1", missing=True), node2=_Node("ch2", missing=True))
    with pytest.raises(RuntimeError, match="table t exists on no node"):
        lifecycle.quiesce_cluster(cl, ["t"])


def test_quiesce_lost_replica_raises():
    cl = _Cluster(node2=_Node("ch2", missing=True))
    with pytest.raises(RuntimeError, match="table t has total_replicas=2 .* missing on ch2"):
        lifecycle.quiesce_cluster(cl, ["t"])


def test_quiesce_single_replica_table_syncs_only_its_host(monkeypatch):
    _quiet_cluster(monkeypatch)
    cl = _Cluster(node1=_Node("ch1", total_replicas=1), node2=_Node("ch2", missing=True))
    logged = []
    lifecycle.quiesce_cluster(cl, ["t"], log_fn=logged.append)
    assert "SYSTEM SYNC REPLICA t" in cl.node1.sent
    assert cl.node2.sent == []
    assert any("not on ch2" in line for line in logged)


def test_quiesce_plain_merge_tree_is_optimized_on_its_host_without_sync(monkeypatch):
    _quiet_cluster(monkeypatch)
    cl = _Cluster(node1=_Node("ch1", engine="MergeTree"), node2=_Node("ch2", missing=True))
    lifecycle.quiesce_cluster(cl, ["t"])
    assert cl.node1.sent == ["OPTIMIZE TABLE t FINAL"]
    assert cl.node2.sent == []


def test_quiesce_failed_inventory_query_is_not_an_absent_table(monkeypatch):
    _quiet_cluster(monkeypatch)
    cl = _Cluster(node2=_Node("ch2", fail_query=_query_error(62, "syntax error")))
    with pytest.raises(QueryError, match="Code: 62"):
        lifecycle.quiesce_cluster(cl, ["t"])


def test_quiesce_sync_failure_on_existing_table_still_raises():
    cl = _Cluster(node1=_Node("ch1", fail_sync=_query_error(36, "t is not replicated")))
    with pytest.raises(QueryError, match="Code: 36"):
        lifecycle.quiesce_cluster(cl, ["t"])
    assert not any(q.startswith("OPTIMIZE") for q in cl.node1.sent + cl.node2.sent)


def test_quiesce_syncs_every_node_for_every_declared_table(monkeypatch):
    monkeypatch.setattr(lifecycle, "_cluster_counts",
                        lambda *a, **kw: {"repl": 0, "mut": 0, "merges": 0, "errored": 0,
                                          "backlog": 0})
    monkeypatch.setattr(lifecycle.time, "sleep", lambda s: None)
    cl = _Cluster()
    lifecycle.quiesce_cluster(cl, ["a", "b"])
    for node in cl.nodes():
        syncs = [q for q in node.sent if q.startswith("SYSTEM SYNC REPLICA")]
        assert syncs == ["SYSTEM SYNC REPLICA a", "SYSTEM SYNC REPLICA b"]
        first_optimize = next(i for i, q in enumerate(node.sent) if q.startswith("OPTIMIZE"))
        assert first_optimize > node.sent.index("SYSTEM SYNC REPLICA b")
