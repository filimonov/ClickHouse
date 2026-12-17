"""`cas-fsck --detail` rows carry the product's class labels; `run_fsck` hands them back under the harness names."""
import subprocess

from soak.fsck import run_fsck
from tests.fsck_samples import DETAIL_FSCK_LINE


def _completed(stdout):
    return subprocess.CompletedProcess(args=["docker", "exec", "fake"], returncode=0, stdout=stdout, stderr="")


def _detail(monkeypatch, *rows):
    out = DETAIL_FSCK_LINE + "\n" + "".join("\t".join(map(str, r)) + "\n" for r in rows)
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: _completed(out))
    return run_fsck("c", detail=True, timeout_s=60)


def test_the_three_renamed_labels_come_back_under_the_harness_names(monkeypatch):
    res = _detail(monkeypatch,
                  ("missing", "blobs/aa/1", 10),
                  ("manifest-unreferenced", "cas/manifests/t/m1", 20),
                  ("key-unparsable", "cas/ns/odd", 30))
    assert [(r["class"], r["key"]) for r in res["detail"]] == [
        ("dangling", "blobs/aa/1"), ("unreachable", "cas/manifests/t/m1"), ("lifeless-key", "cas/ns/odd")]
    assert "unknown_detail_classes" not in res


def test_labels_that_did_not_change_pass_through(monkeypatch):
    res = _detail(monkeypatch, ("reachable", "k1", 1), ("pending-gc", "k2", 2), ("stale-edge", "k3", 3))
    assert [r["class"] for r in res["detail"]] == ["reachable", "pending-gc", "stale-edge"]


def test_a_retired_label_is_reported_as_unknown_not_read_as_a_class(monkeypatch):
    res = _detail(monkeypatch, ("lifeless-key", "k", 1), ("dangling", "k", 1), ("unreachable", "k", 1))
    assert res["detail"] == []
    assert res["unknown_detail_classes"] == ["dangling", "lifeless-key", "unreachable"]
