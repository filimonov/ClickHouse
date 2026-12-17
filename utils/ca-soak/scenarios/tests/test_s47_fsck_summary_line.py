"""S47 `_fsck`: the summary line of `cas-fsck` is the one that starts with the verdict, `status=`."""
import subprocess

from scenarios.cards import s47_decommission_under_load as s47
from tests.fsck_samples import CLEAN_FSCK_LINE


def test_the_status_led_line_is_parsed_and_progress_lines_are_skipped(monkeypatch):
    out = "cas-fsck: listing - 5 objects\n" + CLEAN_FSCK_LINE + "\n"
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: subprocess.CompletedProcess(a, 0, stdout=out, stderr=""))
    res = s47._fsck()
    assert res["status"] == "Ok" and res["dangling"] == 0 and res["reachable"] == 4
