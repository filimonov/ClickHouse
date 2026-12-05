"""A `cas-gc-dryrun` that RAN and failed is a failure of the run, not a skipped gate.

`docker exec` problems (no such container, not running, applet missing) mean the tool never ran and stay
`FsckUnavailable`. Any other nonzero exit is the product reporting a problem through its exit code."""
import subprocess

import pytest

from soak import run as run_mod
from soak.checker import CheckpointFailure
from soak.fsck import DryRunFailed, FsckUnavailable, run_dryrun
from tests.fsck_samples import CLEAN_DRYRUN_OUTPUT, REFUSED_SHARD_LINE
from tests.test_checkpoint_stale_edge import CLEAN_SUMMARY, _Cluster, _Driver, _Model

CORRUPTED = "Code: 246. DB::Exception: cas-gc-dryrun: a GC round refuses the runs of 1 GC shard(s) as corrupt. (CORRUPTED_DATA)\n"
PREVIEW = "blobs_previewed=1\nis_snapshot_adopted=1\nUnreachable\tp/blobs/xxh3/aa/aa1\t10\n"


def _completed(rc, stdout="", stderr=""):
    return subprocess.CompletedProcess(args=["docker", "exec", "fake"], returncode=rc, stdout=stdout, stderr=stderr)


@pytest.mark.parametrize("rc,stderr", [
    (125, "Error response from daemon: No such container: gone\n"),
    (1, "Error response from daemon: container abc is not running\n"),
    (127, "OCI runtime exec failed: exec failed: executable file not found in $PATH\n"),
])
def test_docker_exec_failure_stays_unavailable(monkeypatch, rc, stderr):
    # Passes on unchanged code too: it pins the half of the split that must not move.
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: _completed(rc, stderr=stderr))
    with pytest.raises(FsckUnavailable):
        run_dryrun("gone", timeout_s=30)


def test_tool_failure_with_empty_stdout_is_DryRunFailed(monkeypatch):
    # Unchanged code raises FsckUnavailable here, which the caller records as a skip.
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: _completed(1, stderr=CORRUPTED))
    with pytest.raises(DryRunFailed, match="CORRUPTED_DATA") as ei:
        run_dryrun("c", timeout_s=30)
    assert ei.value.exit_code == 1
    assert not isinstance(ei.value, FsckUnavailable)


def test_tool_failure_after_printing_the_preview_is_DryRunFailed(monkeypatch):
    # The product prints the preview, then throws CORRUPTED_DATA when it refused a shard. Unchanged
    # code returns the parsed preview with `exit_code=1` and every caller ignores the exit code.
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: _completed(1, stdout=PREVIEW + REFUSED_SHARD_LINE + "\n", stderr=CORRUPTED))
    with pytest.raises(DryRunFailed):
        run_dryrun("c", timeout_s=30)


def test_zero_exit_is_a_pass_whatever_stderr_says(monkeypatch):
    # Control: a clean exit must not be reclassified by stderr text, even text that looks like an error.
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: _completed(0, stdout=PREVIEW, stderr=CORRUPTED))
    res = run_dryrun("c", timeout_s=30)
    assert res["blobs_previewed"] == 1 and res["exit_code"] == 0


def test_zero_exit_with_normal_preview_passes(monkeypatch):
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: _completed(0, stdout=CLEAN_DRYRUN_OUTPUT))
    assert run_dryrun("c", timeout_s=30)["blobs_previewed"] == 0


def test_checkpoint_fails_when_the_dryrun_ran_and_failed(monkeypatch):
    # Unchanged code: `FsckUnavailable` -> skipped gate, no failure (and `DryRunFailed` does not exist).
    logged = []
    monkeypatch.setattr(run_mod, "quiesce", lambda cluster, table: 1000)
    monkeypatch.setattr(run_mod, "query_aggregates", lambda node, table: {"count": 0, "sum": 0})
    monkeypatch.setattr(run_mod, "compare_aggregates", lambda *a, **k: None)
    monkeypatch.setattr(run_mod, "drive_gc_to_fixpoint", lambda *a, **k: 0)
    monkeypatch.setattr(run_mod, "pool_size", lambda *a, **k: (0, 0))
    monkeypatch.setattr(run_mod, "log", lambda msg: logged.append(msg))
    monkeypatch.setattr(run_mod.convergence, "highest_committed_round", lambda nodes, **k: 10)
    monkeypatch.setattr(run_mod.convergence, "wait_for_committed_rounds", lambda nodes, **k: [11, 12])
    monkeypatch.setattr(run_mod, "run_fsck", lambda *a, **k: dict(CLEAN_SUMMARY))

    def failed(*a, **k):
        raise DryRunFailed("cas-gc-dryrun failed on c", exit_code=1, stderr_tail=CORRUPTED)

    monkeypatch.setattr(run_mod, "run_dryrun", failed)
    skipped_before = len(run_mod.SKIPPED_FSCK_GATES)
    with pytest.raises(CheckpointFailure, match="cas-gc-dryrun"):
        run_mod.checkpoint(_Driver(), _Cluster(), _Model(), phase=1)
    assert len(run_mod.SKIPPED_FSCK_GATES) == skipped_before
    assert not any("dryrun_subset=ok" in m for m in logged), logged
