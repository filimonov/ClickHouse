"""`soak.gc_rebuild`: the answers of `SYSTEM CAS GC REBUILD` and of the log rows that report its round.

Samples are the product's: the `Queued` row is the one `test_gc_rebuild_round_on_two_servers` asserts, the refusal
texts are the table in `debugging.md#sql-gc-rebuild`, the `counters` are the `ReplayOwners` phase keys of the
`cas_gc_log.md` phase-metrics table.
"""
import json

import pytest

from soak import gc_rebuild
from soak.cluster import QueryError
from soak.gc_rebuild import RebuildError, RebuildRefused, RebuildTimeout

DISK = "ca"
LEADER_GC_ID = "gc-7f3a"
ROOT = "ca_soak_ch1"
QUEUED = "\t".join([DISK, LEADER_GC_ID, "Queued", "1"])
QUEUED_WITHOUT_FORCE = "\t".join([DISK, LEADER_GC_ID, "Queued", "0"])
NOT_LEADER_TEXT = (f"CAS GC rebuild refused: the GC lease is held by {LEADER_GC_ID} on server root '{ROOT}'; "
                   "run the command on the server that holds it")
NOT_LEADER_BODY = f"Code: 36. DB::Exception: {NOT_LEADER_TEXT}. (BAD_ARGUMENTS) (version 26.8)\n"
STOPPED_BODY = ("Code: 36. DB::Exception: CAS GC rebuild refused: GC is stopped on this server; "
                "run SYSTEM CAS GC START first. (BAD_ARGUMENTS)\n")
READABLE_BODY = ("Code: 36. DB::Exception: CAS GC rebuild refused: gc/state is readable; "
                 "FORCE replaces a readable baseline. (BAD_ARGUMENTS)\n")
DISABLED_BODY = "Code: 36. DB::Exception: Garbage collection is not enabled on this content-addressed disk. (BAD_ARGUMENTS)\n"
COUNTERS = {"namespaces_read": 1, "gc_shards": 3, "refs_committed": 2, "precommits_live": 0, "blob_references": 2,
            "adopted_seal_generation": 5, "is_forced": 1, "is_baseline_absent": 0}
SINCE = "2026-12-05 10:00:00.000000"


class FakeNode:
    """Answers each query by the first rule whose key occurs in it; records every statement."""

    def __init__(self, container, rules):
        self.container = container
        self.rules = rules
        self.statements = []

    def query(self, sql, timeout=None, settings=None):
        self.statements.append(sql)
        for key, answer in self.rules:
            if key in sql:
                if callable(answer):
                    answer = answer()
                if isinstance(answer, Exception):
                    raise answer
                return answer
        raise AssertionError(f"unexpected query: {sql}")

    command = query


def refusal(body):
    return QueryError("ch2", 400, body, f"SYSTEM CAS GC REBUILD FORCE {DISK}")


def gc_node(container, is_leader, gc_id, leader_gc_id, extra=()):
    return FakeNode(container, [*extra, ("FROM system.cas_gc ", f"{is_leader}\t{gc_id}\t{leader_gc_id}\n")])


class Clock:
    """A clock that moves one second on every read, and a sleep that does not wait."""

    def __init__(self):
        self.t = 0.0

    def now(self):
        self.t += 1.0
        return self.t

    def sleep(self, s):
        pass


# --- the Queued answer ------------------------------------------------------------------------------------------------

def test_queued_row_is_parsed():
    q = gc_rebuild.parse_queued(QUEUED + "\n", DISK, force=True)
    assert (q.gc_id, q.is_forced) == (LEADER_GC_ID, True)


def test_queued_without_force_reads_is_forced_zero():
    assert gc_rebuild.parse_queued(QUEUED_WITHOUT_FORCE, DISK, force=False).is_forced is False


@pytest.mark.parametrize("text", [
    "\t".join([DISK, LEADER_GC_ID, "Ok", "1"]),                  # a status the command does not produce
    "\t".join([DISK, "Queued", "None", LEADER_GC_ID, "1"]),      # the old column order, with `reason_code`
    "\t".join(["other", LEADER_GC_ID, "Queued", "1"]),           # another disk
    "\t".join([DISK, LEADER_GC_ID, "Queued", "0"]),              # FORCE was asked, the row says it was not
    "\t".join([DISK, LEADER_GC_ID, "Queued"]),                   # a column missing
    "",
])
def test_anything_but_the_documented_queued_row_is_an_error(text):
    with pytest.raises(RebuildError):
        gc_rebuild.parse_queued(text, DISK, force=True)


# --- refusals ---------------------------------------------------------------------------------------------------------

def test_not_leader_refusal_names_the_owner():
    r = gc_rebuild.parse_refusal(refusal(NOT_LEADER_BODY))
    assert isinstance(r, RebuildRefused)
    assert r.owner_gc_id == LEADER_GC_ID
    assert NOT_LEADER_TEXT in str(r)


@pytest.mark.parametrize("body", [STOPPED_BODY, READABLE_BODY])
def test_other_refusals_have_no_owner(body):
    r = gc_rebuild.parse_refusal(refusal(body))
    assert isinstance(r, RebuildRefused) and r.owner_gc_id is None


def test_an_error_that_is_not_the_refusal_is_not_parsed_as_one():
    assert gc_rebuild.parse_refusal(refusal(DISABLED_BODY)) is None


def test_send_raises_the_refusal():
    node = FakeNode("ch2", [("SYSTEM CAS GC REBUILD", refusal(NOT_LEADER_BODY))])
    with pytest.raises(RebuildRefused) as e:
        gc_rebuild.send_rebuild(node, DISK, force=True)
    assert e.value.owner_gc_id == LEADER_GC_ID


def test_send_lets_other_server_errors_through():
    node = FakeNode("ch2", [("SYSTEM CAS GC REBUILD", refusal(DISABLED_BODY))])
    with pytest.raises(QueryError):
        gc_rebuild.send_rebuild(node, DISK, force=True)


def test_send_spells_force_only_when_asked():
    node = FakeNode("ch1", [("SYSTEM CAS GC REBUILD", QUEUED_WITHOUT_FORCE)])
    gc_rebuild.send_rebuild(node, DISK, force=False)
    assert node.statements == [f"SYSTEM CAS GC REBUILD {DISK}"]


# --- the leader -------------------------------------------------------------------------------------------------------

def test_leader_is_the_node_the_others_name():
    ch1 = gc_node("ch1", 1, LEADER_GC_ID, LEADER_GC_ID)
    ch2 = gc_node("ch2", 0, "gc-other", LEADER_GC_ID)
    leader, gc_id = gc_rebuild.find_leader([ch2, ch1], DISK)
    assert (leader, gc_id) == (ch1, LEADER_GC_ID)


def test_leader_search_times_out_when_the_follower_names_nobody():
    ch1 = gc_node("ch1", 1, LEADER_GC_ID, LEADER_GC_ID)
    ch2 = gc_node("ch2", 0, "gc-other", "")
    clock = Clock()
    with pytest.raises(RebuildError, match="no single GC leader"):
        gc_rebuild.find_leader([ch1, ch2], DISK, timeout_s=5, sleep_fn=clock.sleep, now_fn=clock.now)


def test_two_leaders_are_not_a_leader():
    ch1 = gc_node("ch1", 1, "gc-a", "gc-a")
    ch2 = gc_node("ch2", 1, "gc-b", "gc-b")
    clock = Clock()
    with pytest.raises(RebuildError):
        gc_rebuild.find_leader([ch1, ch2], DISK, timeout_s=3, sleep_fn=clock.sleep, now_fn=clock.now)


# --- the round row and the counters -----------------------------------------------------------------------------------

def finished_round(status="Ok", error="", gc_generation="7"):
    return "\t".join(["attempt-1", status, error, gc_generation]) + "\n"


def leader_node(round_answer, counters=COUNTERS):
    return gc_node("ch1", 1, LEADER_GC_ID, LEADER_GC_ID, extra=[
        ("FLUSH LOGS", ""),
        ("phase = 'ReplayOwners'", json.dumps(counters) + "\n" if counters is not None else ""),
        ("FROM system.cas_gc_log", round_answer),
        ("now64", SINCE + "\n"),
    ])


def test_finished_round_is_returned_with_its_counters():
    node = leader_node(finished_round())
    out = gc_rebuild.wait_rebuild_round(node, DISK, SINCE, timeout_s=10)
    assert out.succeeded and out.is_committed
    assert (out.status, out.error) == ("Ok", "")
    assert out.counters == COUNTERS
    assert (out.leader_container, out.gc_id, out.round_attempt_id) == ("ch1", LEADER_GC_ID, "attempt-1")


def test_the_round_row_is_read_for_the_rebuild_trigger_after_the_request():
    node = leader_node(finished_round())
    gc_rebuild.wait_rebuild_round(node, DISK, SINCE, timeout_s=10)
    q = next(s for s in node.statements if "FROM system.cas_gc_log" in s and "RoundFinish" in s)
    assert "trigger = 'Rebuild'" in q and "event_type = 'RoundFinish'" in q and f"toDateTime64('{SINCE}', 6)" in q


def test_a_failed_round_is_returned_not_raised():
    err = "gc/state changed under the rebuild (a competing writer) — re-run"
    node = leader_node(finished_round(status="Failed", error=err, gc_generation="\\N"), counters=None)
    out = gc_rebuild.wait_rebuild_round(node, DISK, SINCE, timeout_s=10)
    assert not out.succeeded and not out.is_committed
    assert (out.status, out.error) == ("Failed", err)
    assert out.counters == {}


def test_the_counters_are_the_replay_phase_row_of_the_same_attempt():
    node = leader_node(finished_round())
    gc_rebuild.wait_rebuild_round(node, DISK, SINCE, timeout_s=10)
    q = next(s for s in node.statements if "phase = 'ReplayOwners'" in s)
    assert "gc_round_attempt_id = 'attempt-1'" in q and "event_type = 'PhaseFinish'" in q and "FROM system.cas_gc_log" in q


def test_a_round_row_without_four_fields_is_an_error():
    with pytest.raises(RebuildError):
        gc_rebuild.wait_rebuild_round(leader_node("attempt-1\tOk\tNone\t\t1\n"), DISK, SINCE, timeout_s=10)


def test_counters_without_the_seal_generation_keep_it_absent():
    counters = {k: v for k, v in COUNTERS.items() if k != "adopted_seal_generation"}
    out = gc_rebuild.wait_rebuild_round(leader_node(finished_round(), counters=counters), DISK, SINCE, timeout_s=10)
    assert "adopted_seal_generation" not in out.counters


def test_the_wait_polls_until_the_round_finishes():
    answers = iter(["", "", finished_round()])
    node = leader_node(lambda: next(answers))
    clock = Clock()
    out = gc_rebuild.wait_rebuild_round(node, DISK, SINCE, timeout_s=100, sleep_fn=clock.sleep, now_fn=clock.now)
    assert out.succeeded
    assert sum("FROM system.cas_gc_log" in s and "RoundFinish" in s for s in node.statements) == 3


def test_the_wait_times_out():
    node = leader_node("")
    clock = Clock()
    with pytest.raises(RebuildTimeout, match="no finished Rebuild round on ch1"):
        gc_rebuild.wait_rebuild_round(node, DISK, SINCE, timeout_s=5, sleep_fn=clock.sleep, now_fn=clock.now)


# --- the whole call ---------------------------------------------------------------------------------------------------

def test_rebuild_asks_the_leader_only_and_returns_its_round():
    ch1 = leader_node(finished_round(), counters=COUNTERS)
    ch1.rules.insert(0, ("SYSTEM CAS GC REBUILD", QUEUED))
    ch2 = gc_node("ch2", 0, "gc-other", LEADER_GC_ID, extra=[("SYSTEM CAS GC REBUILD", AssertionError("sent to the follower"))])
    out = gc_rebuild.rebuild([ch2, ch1], DISK, force=True, timeout_s=10)
    assert out.succeeded and out.counters == COUNTERS
    assert f"SYSTEM CAS GC REBUILD FORCE {DISK}" in ch1.statements
    assert not any("REBUILD" in s for s in ch2.statements)


def test_rebuild_reads_the_round_after_the_request_was_sent():
    ch1 = leader_node(finished_round())
    ch1.rules.insert(0, ("SYSTEM CAS GC REBUILD", QUEUED))
    ch2 = gc_node("ch2", 0, "gc-other", LEADER_GC_ID)
    gc_rebuild.rebuild([ch1, ch2], DISK, timeout_s=10)
    order = [("now64" in s, "SYSTEM CAS GC REBUILD" in s, "RoundFinish" in s) for s in ch1.statements]
    since_at = next(i for i, o in enumerate(order) if o[0])
    sent_at = next(i for i, o in enumerate(order) if o[1])
    read_at = next(i for i, o in enumerate(order) if o[2])
    assert since_at < sent_at < read_at


def test_rebuild_on_a_refusing_leader_raises():
    ch1 = leader_node(finished_round())
    ch1.rules.insert(0, ("SYSTEM CAS GC REBUILD", refusal(STOPPED_BODY)))
    ch2 = gc_node("ch2", 0, "gc-other", LEADER_GC_ID)
    with pytest.raises(RebuildRefused):
        gc_rebuild.rebuild([ch1, ch2], DISK, timeout_s=10)
    assert not any("FROM system.cas_gc_log" in s for s in ch1.statements)
