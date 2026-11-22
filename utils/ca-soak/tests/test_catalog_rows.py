import json
import os

import pytest

from soak import catalog_rows
from soak.catalog_rows import CatalogUnreadable, parse_catalog

FIXTURE = os.path.join(os.path.dirname(__file__), "data", "soak_12h_ref_catalog.raw")
HEADER = '{"type":"cas_ref_catalog","v":1}'


def life(n):
    return f"{n:032x}"


def entry(ns, n, state="live", **extra):
    d = {"kind": "entry", "ns": ns, "state": state, "life": life(n)}
    d.update(extra)
    return json.dumps(d, separators=(",", ":"))


def catalog(*entries, n=None):
    return "\n".join([HEADER, *entries, json.dumps({"n": len(entries) if n is None else n})]) + "\n"


def mixed():
    return catalog(
        entry("ca_soak_ch1/store/aaa/a@cas@", 1),
        entry("ca_soak_ch1/store/bbb/b@cas@", 2, "creating", creator="ca_soak_ch1", creator_epoch=3, creator_fence=4),
        entry("ca_soak_ch2/store/ccc/c@cas@", 3, "removing", remove_round=9),
        entry("ca_soak_ch2/store/ddd/d@cas@", 4),
    )


def test_real_12h_catalog_is_23_live_rows():
    with open(FIXTURE) as f:
        rows = parse_catalog(f.read())
    assert len(rows.rows) == 23
    assert rows.count_by_state() == {"live": 23, "creating": 0, "removing": 0}
    assert rows.rows[0].ns == "ca_soak_ch1/store/03f/03fabb77-2275-4acb-9da1-33c68fc58e88@cas@"
    assert rows.rows[0].life == "68a69d87c0ac7082d4e1545b288fcafd"


def test_text_without_final_newline_parses():
    assert len(parse_catalog(mixed().rstrip("\n")).rows) == 4


def test_each_state_is_counted_and_creating_fields_are_kept():
    rows = parse_catalog(mixed())
    assert rows.count_by_state() == {"live": 2, "creating": 1, "removing": 1}
    c = [r for r in rows.rows if r.state == "creating"][0]
    assert (c.creator, c.creator_epoch) == ("ca_soak_ch1", 3)


def test_empty_catalog_with_header_and_trailer_is_zero_rows():
    assert parse_catalog(catalog()).count_by_state() == {"live": 0, "creating": 0, "removing": 0}


def good_lines():
    return mixed().splitlines()


@pytest.mark.parametrize("text", [
    "",
    "\n",
    HEADER + "\n",
    "\n".join(good_lines()[:2]) + '\n{"kind":"entry","ns":"x/s',                   # cut mid-row
    "\n".join(good_lines()[:-1]) + "\n",                                          # cut before the trailer
    catalog(entry("a/x", 1), entry("a/y", 2), n=3),                               # wrong trailer count
    catalog(entry("a/x", 1, "dropped")),                                          # unknown state
    '{"type":"other","v":1}\n{"n":0}\n',                                          # wrong header
    mixed() + entry("zz/q", 9) + "\n",                                            # text after the trailer
    catalog(entry("a/y", 1), entry("a/x", 2)),                                    # ns not ascending
    catalog(entry("a/x", 1, "creating", creator="r", creator_epoch=1)),           # creating without fence
    catalog(entry("a/x", 1, "removing")),                                         # removing without remove_round
    catalog(entry("a/x", 1, creator="r", creator_epoch=1, creator_fence=1)),      # live with creator
    catalog(entry("a/x", 0)),                                                     # all-zero life
])
def test_unreadable_text_raises(text):
    with pytest.raises(CatalogUnreadable):
        parse_catalog(text)


def test_unreadable_reason_is_not_empty():
    with pytest.raises(CatalogUnreadable) as e:
        parse_catalog("")
    assert str(e.value)


def live_rows(k):
    return parse_catalog(catalog(*[entry(f"ca_soak_ch1/store/{i:03d}/u{i}@cas@", i + 1) for i in range(k)]))


def test_line_normal_case():
    assert catalog_rows.summary_line(parse_catalog(mixed()), (3, 4)) == (
        "catalog rows after drain: live 2, creating 1, removing 1 (user tables: 3 on server 1, 4 on server 2)")


def test_line_without_table_counts_has_no_parenthesis():
    assert catalog_rows.summary_line(parse_catalog(mixed())) == "catalog rows after drain: live 2, creating 1, removing 1"


def test_live_rows_listing_heading_and_row_format():
    lines = catalog_rows.live_row_lines(live_rows(2))
    assert lines[0] == ("catalog rows left in state live (known open product defect: "
                        "a CREATE interrupted after its namespace turned live leaves its row):")
    assert lines[1] == f"  ca_soak_ch1/store/000/u0@cas@ life {life(1)} creator root ca_soak_ch1 epoch n/a"
    assert len(lines) == 3


def test_live_rows_listing_is_capped_at_50():
    lines = catalog_rows.live_row_lines(live_rows(53))
    assert len(lines) == 1 + 50 + 1 and lines[-1] == "... and 3 more"
    assert len(catalog_rows.live_row_lines(live_rows(50))) == 51


def test_no_live_rows_no_listing():
    assert catalog_rows.live_row_lines(parse_catalog(catalog())) == []


def test_unreadable_line():
    assert catalog_rows.unavailable_line("boom") == "catalog rows after drain: n/a (boom)"


class FakeNode:
    pass


def observe(tmp_path, reader, tables=None):
    logs = []
    ret = catalog_rows.observe_after_drain({1: FakeNode(), 2: FakeNode()}, str(tmp_path), logs.append, reader=reader, tables=tables)
    return ret, logs


def test_observe_logs_and_saves_exactly_the_parsed_bytes(tmp_path):
    text = mixed().rstrip("\n")
    ret, logs = observe(tmp_path, lambda node: text, tables=(0, 0))
    assert ret is None
    assert logs[0] == "catalog rows after drain: live 2, creating 1, removing 1 (user tables: 0 on server 1, 0 on server 2)"
    assert open(tmp_path / catalog_rows.EVIDENCE_FILE).read() == text
    assert len(logs) == 1 + 3


def test_observe_real_catalog_lists_23(tmp_path):
    text = open(FIXTURE).read()
    ret, logs = observe(tmp_path, lambda node: text)
    assert logs[0] == "catalog rows after drain: live 23, creating 0, removing 0"
    assert len([l for l in logs if l.startswith("  ca_soak_ch")]) == 23


def test_observe_unreadable_text_logs_na_and_saves_nothing(tmp_path):
    ret, logs = observe(tmp_path, lambda node: "")
    assert len(logs) == 1 and logs[0].startswith("catalog rows after drain: n/a (")
    assert not (tmp_path / catalog_rows.EVIDENCE_FILE).exists()


def test_observe_tries_the_next_server_when_one_fails(tmp_path):
    seen = []

    def reader(node):
        seen.append(node)
        if len(seen) == 1:
            raise RuntimeError("first down")
        return mixed()
    ret, logs = observe(tmp_path, reader)
    assert len(seen) == 2 and logs[0].startswith("catalog rows after drain: live 2")


def test_observe_all_readers_failing_logs_na(tmp_path):
    def reader(node):
        raise RuntimeError("no route")
    ret, logs = observe(tmp_path, reader)
    assert logs == ["catalog rows after drain: n/a (RuntimeError: no route)"]


def test_observe_never_raises_even_when_logging_and_saving_fail(tmp_path):
    def bad_log(_):
        raise OSError("log gone")
    assert catalog_rows.observe_after_drain({1: FakeNode()}, str(tmp_path / "missing" / "dir"), bad_log,
                                            reader=lambda node: mixed()) is None
    assert catalog_rows.observe_after_drain({1: FakeNode()}, str(tmp_path), bad_log,
                                            reader=lambda n: (_ for _ in ()).throw(ValueError("x"))) is None


def test_observe_takes_no_failure_sink_so_it_cannot_change_the_verdict():
    import inspect
    params = inspect.signature(catalog_rows.observe_after_drain).parameters
    assert set(params) == {"nodes", "run_dir", "log_fn", "reader", "tables"}


def test_profile_calls_the_observation_between_the_drain_and_the_evidence_steps():
    src = open(os.path.join(os.path.dirname(__file__), "..", "soak", "profile.py")).read()
    i = src.index("catalog_rows.observe_after_drain(")
    assert src.index("objects left after drain (offline fsck)") < i < src.index("stand.copy_evidence()")
    assert "harness.append" not in src[i - 200:i + 200]
