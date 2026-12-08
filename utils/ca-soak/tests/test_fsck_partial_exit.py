"""A partial `cas-fsck` scan without findings is a SKIPPED gate: it neither passes nor fails a checkpoint.

Both product behaviours are covered: a binary that exits 0 on a deadline-truncated scan, and one that
exits nonzero with `TIMEOUT_EXCEEDED` on stderr after printing the same summary line.
"""
import subprocess

import pytest

from soak import run as run_mod
from soak import fsck as fsck_mod
from soak.checker import CheckpointFailure
from soak.fsck import FsckTimeout, FsckUnavailable, run_fsck
from tests.fsck_samples import fsck_line
from tests.test_checkpoint_stale_edge import _Cluster, _Driver, _Model

_TIMEOUT_STDERR = ("cas-fsck: listing - 5 objects, 1 pages\n"
                   "Code: 159. DB::Exception: cas-fsck: deadline exceeded. (TIMEOUT_EXCEEDED)\n")


def _summary(*, partial=False, dangling=0, corrupted=0):
    """The verdict is what the product derives: the first hard finding, else `ScanPartial` on a partial scan."""
    reason = "BlobMissing" if dangling else "GCRunCorrupted" if corrupted else "ScanPartial" if partial else ""
    return fsck_line(status="Ok" if reason == "" else "Failed", first_failure_reason=reason, is_partial=int(partial),
                     blobs_reachable=7, blobs_missing=dangling, gc_runs_corrupted=corrupted) + "\n"


def _completed(rc, stdout="", stderr=""):
    return subprocess.CompletedProcess(args=["docker", "exec", "fake"], returncode=rc, stdout=stdout, stderr=stderr)


# (name, returncode, stdout, stderr)
COMPLETE = ("complete", 0, _summary(), "")
PARTIAL_EXIT0 = ("partial-exit0", 0, _summary(partial=True), "")
PARTIAL_EXIT1 = ("partial-exit1", 1, _summary(partial=True), _TIMEOUT_STDERR)
FINDING = ("finding", 1, _summary(dangling=3), "Code: 36. DB::Exception: cas-fsck: 3 reachable object(s) MISSING\n")
NO_SUMMARY = ("no-summary", 1, "", "Code: 246. DB::Exception: boom. (CORRUPTED_DATA)\n")
PARTIAL_EXIT0_DANGLING = ("partial-exit0-dangling", 0, _summary(partial=True, dangling=2), "")
PARTIAL_EXIT1_DANGLING = ("partial-exit1-dangling", 1, _summary(partial=True, dangling=2), _TIMEOUT_STDERR)
PARTIAL_EXIT1_CORRUPTED = ("partial-exit1-corrupted", 1, _summary(partial=True, corrupted=1), _TIMEOUT_STDERR)


def _fake(case):
    _, rc, out, err = case
    return lambda *a, **kw: _completed(rc, stdout=out, stderr=err)


# ---------------------------------------------------------------------------
# run_fsck level
# ---------------------------------------------------------------------------

def test_complete_scan_returns_the_summary(monkeypatch):
    # Control: passes on the unchanged harness.
    monkeypatch.setattr(subprocess, "run", _fake(COMPLETE))
    assert run_fsck("c", detail=False, timeout_s=60, partial=True)["dangling"] == 0


@pytest.mark.parametrize("case", [PARTIAL_EXIT0, PARTIAL_EXIT1], ids=lambda c: c[0])
def test_partial_scan_without_findings_is_a_skipped_probe(monkeypatch, case):
    # Unchanged harness: exit 0 returns the dict (read as a pass); exit 1 returns it too and the caller
    # then fails on `exit_code != 0`. Neither raises.
    monkeypatch.setattr(subprocess, "run", _fake(case))
    with pytest.raises(FsckTimeout, match="partial"):
        run_fsck("c", detail=False, timeout_s=60, partial=True)


def test_skip_message_carries_the_reason_and_the_stderr_tail(monkeypatch):
    # Unchanged harness: nothing raises, so there is no message at all.
    monkeypatch.setattr(subprocess, "run", _fake(PARTIAL_EXIT1))
    with pytest.raises(FsckTimeout) as ei:
        run_fsck("my-container", detail=False, timeout_s=60, partial=True)
    text = str(ei.value)
    assert "ScanPartial" in text and "deadline exceeded" in text and "my-container" in text
    assert "TIMEOUT_EXCEEDED" in text and "exit=1" in text


def test_skipped_probe_still_hands_back_the_counts_it_had(monkeypatch):
    monkeypatch.setattr(subprocess, "run", _fake(PARTIAL_EXIT0))
    with pytest.raises(FsckTimeout) as ei:
        run_fsck("c", detail=False, timeout_s=60, partial=True)
    assert ei.value.result["reachable"] == 7 and ei.value.result["partial"] == 1


@pytest.mark.parametrize("case", [PARTIAL_EXIT0_DANGLING, PARTIAL_EXIT1_DANGLING, PARTIAL_EXIT1_CORRUPTED],
                         ids=lambda c: c[0])
def test_partial_scan_with_findings_returns_the_counts(monkeypatch, case):
    # Passes on the unchanged harness (it never raises); guards that the new skip does not swallow a finding.
    monkeypatch.setattr(subprocess, "run", _fake(case))
    res = run_fsck("c", detail=False, timeout_s=60, partial=True)
    assert res["partial"] == 1 and (res["dangling"] or res["corrupted_runs"])


def test_finding_without_partial_returns_the_counts(monkeypatch):
    # Control: passes on the unchanged harness.
    monkeypatch.setattr(subprocess, "run", _fake(FINDING))
    assert run_fsck("c", detail=False, timeout_s=60)["exit_code"] == 1


def test_no_summary_is_still_unavailable_and_not_a_timeout(monkeypatch):
    # Control: passes on the unchanged harness.
    monkeypatch.setattr(subprocess, "run", _fake(NO_SUMMARY))
    with pytest.raises(FsckUnavailable) as ei:
        run_fsck("c", detail=False, timeout_s=60, partial=True)
    assert not isinstance(ei.value, FsckTimeout)


# ---------------------------------------------------------------------------
# checkpoint level: the real `run_fsck`, only the subprocess is faked
# ---------------------------------------------------------------------------

@pytest.fixture
def cp(monkeypatch):
    state = {"log": []}
    monkeypatch.setattr(run_mod, "quiesce", lambda cluster, table: 1000)
    monkeypatch.setattr(run_mod, "query_aggregates", lambda node, table: {"count": 0, "sum": 0})
    monkeypatch.setattr(run_mod, "compare_aggregates", lambda *a, **k: None)
    monkeypatch.setattr(run_mod, "drive_gc_to_fixpoint", lambda *a, **k: 0)
    monkeypatch.setattr(run_mod, "run_dryrun", lambda *a, **k: {"blobs_previewed": 0, "entries": []})
    monkeypatch.setattr(run_mod, "pool_size", lambda *a, **k: (0, 0))
    monkeypatch.setattr(run_mod, "log", lambda msg: state["log"].append(msg))
    monkeypatch.setattr(run_mod.convergence, "highest_committed_round", lambda nodes, **k: 10)
    monkeypatch.setattr(run_mod.convergence, "wait_for_committed_rounds", lambda nodes, **k: [11, 12])
    monkeypatch.setattr(run_mod.harness_failures, "add", lambda text: None)
    state["skipped_before"] = len(run_mod.SKIPPED_FSCK_GATES)

    def run(case):
        monkeypatch.setattr(subprocess, "run", _fake(case))
        return run_mod.checkpoint(_Driver(), _Cluster(), _Model(), phase=1)

    state["run"] = run
    state["new_skips"] = lambda: run_mod.SKIPPED_FSCK_GATES[state["skipped_before"]:]
    return state


def test_checkpoint_passes_on_a_complete_clean_scan(cp):
    # Control: passes on the unchanged harness.
    cp["run"](COMPLETE)
    assert cp["new_skips"]() == []
    assert any("stale_edge=0" in m for m in cp["log"])


@pytest.mark.parametrize("case", [PARTIAL_EXIT0, PARTIAL_EXIT1], ids=lambda c: c[0])
def test_checkpoint_records_a_partial_clean_scan_as_skipped(cp, case):
    # Unchanged harness: exit0 passes the gate and records no skip; exit1 raises CheckpointFailure.
    cp["run"](case)
    skips = cp["new_skips"]()
    assert [label for label, _ in skips][0] == "post-GC summary fsck", skips
    assert "ScanPartial" in skips[0][1]
    assert any("SKIPPING fsck/dryrun asserts" in m for m in cp["log"])


def test_checkpoint_log_line_for_a_nonzero_partial_scan_has_reason_and_stderr_tail(cp):
    # Unchanged harness: CheckpointFailure, no log line.
    cp["run"](PARTIAL_EXIT1)
    line = next(m for m in cp["log"] if "SKIPPING fsck/dryrun asserts" in m)
    assert "deadline exceeded" in line and "TIMEOUT_EXCEEDED" in line


@pytest.mark.parametrize("case", [FINDING, PARTIAL_EXIT0_DANGLING, PARTIAL_EXIT1_DANGLING], ids=lambda c: c[0])
def test_checkpoint_fails_on_findings_partial_or_not(cp, case):
    # Passes on the unchanged harness; guards that the skip does not mask findings.
    with pytest.raises(CheckpointFailure):
        cp["run"](case)
    assert cp["new_skips"]() == []


def test_checkpoint_treats_a_missing_summary_as_a_skip_as_before(cp):
    # Control: passes on the unchanged harness.
    cp["run"](NO_SUMMARY)
    assert [label for label, _ in cp["new_skips"]()][0] == "post-GC summary fsck"


# ---------------------------------------------------------------------------
# The fixpoint poll keeps reading the partial lower bound it always read
# ---------------------------------------------------------------------------

def test_fixpoint_poll_uses_the_partial_lower_bound(monkeypatch):
    # Unchanged harness: `_poll_unreachable` does not exist.
    monkeypatch.setattr(subprocess, "run", _fake(PARTIAL_EXIT1))
    assert run_mod._poll_unreachable() == 0
