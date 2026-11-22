"""A failed tool's stderr is quoted from its END: the error is the last line, progress comes first."""
import subprocess

import pytest

from soak.fsck import FsckUnavailable, run_dryrun, run_fsck, stderr_tail


def _completed(rc, stdout="", stderr=""):
    return subprocess.CompletedProcess(args=["docker", "exec", "fake"], returncode=rc, stdout=stdout, stderr=stderr)


PROGRESS_THEN_ERROR = "".join(f"progress: scanned {i} of 50 namespaces\n" for i in range(50)) \
    + "Code: 246. DB::Exception: snapshot is damaged. (CORRUPTED_DATA)\n"


def test_tail_keeps_the_error_line_after_long_progress():
    out = stderr_tail(PROGRESS_THEN_ERROR)
    assert "CORRUPTED_DATA" in out
    assert out.startswith("...")
    assert len(out) <= 600 + len("...")
    # Cut at a line boundary: the first kept line is a whole progress line.
    assert out[3:].startswith("progress: scanned ")


def test_short_stderr_is_quoted_whole_without_marker():
    assert stderr_tail("boom\n") == "boom"


def test_empty_stderr_stays_empty():
    assert stderr_tail("") == ""


def test_run_fsck_message_contains_the_error_line(monkeypatch):
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: _completed(1, stderr=PROGRESS_THEN_ERROR))
    with pytest.raises(FsckUnavailable, match="CORRUPTED_DATA"):
        run_fsck("c", detail=False, timeout_s=30)
