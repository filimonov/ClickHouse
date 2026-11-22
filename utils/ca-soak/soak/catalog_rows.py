"""Informational read of the pool's namespace catalog (`cas/ref_catalog`) after the drain.

The observation is logged and saved as evidence. It never changes a verdict: `observe_after_drain` takes no
failure sink and never raises.
"""

import json
import os
import re
from dataclasses import dataclass
from typing import Callable, Optional

STATES = ("live", "creating", "removing")
EVIDENCE_FILE = "ref_catalog_after_drain.raw"
MAX_LISTED = 50
_LIFE = re.compile(r"[0-9a-f]{32}")
_CREATING_KEYS = ("creator", "creator_epoch", "creator_fence")


class CatalogUnreadable(Exception):
    """The text is not a complete, valid catalog; the message says why."""


@dataclass(frozen=True)
class CatalogRow:
    ns: str
    life: str
    state: str
    creator: Optional[str] = None
    creator_epoch: Optional[int] = None

    @property
    def root(self) -> str:
        return self.ns.split("/", 1)[0]


@dataclass(frozen=True)
class CatalogRows:
    rows: tuple

    def count_by_state(self) -> dict:
        return {s: sum(1 for r in self.rows if r.state == s) for s in STATES}


def _obj(line: str, what: str) -> dict:
    try:
        d = json.loads(line)
    except ValueError as e:
        raise CatalogUnreadable(f"{what} is not JSON: {e}") from None
    if not isinstance(d, dict):
        raise CatalogUnreadable(f"{what} is not a JSON object")
    return d


def _row(d: dict, i: int) -> CatalogRow:
    what = f"row {i}"
    ns, state, life = d.get("ns"), d.get("state"), d.get("life")
    if not isinstance(ns, str) or not ns:
        raise CatalogUnreadable(f"{what} has no namespace")
    if state not in STATES:
        raise CatalogUnreadable(f"{what} has unknown state {state!r}")
    if not isinstance(life, str) or not _LIFE.fullmatch(life) or life == "0" * 32:
        raise CatalogUnreadable(f"{what} has an invalid life id")
    if [k in d for k in _CREATING_KEYS] != [state == "creating"] * 3:
        raise CatalogUnreadable(f"{what} in state {state} has the wrong creator fields")
    if ("remove_round" in d) != (state == "removing"):
        raise CatalogUnreadable(f"{what} in state {state} has the wrong remove_round")
    return CatalogRow(ns, life, state, d.get("creator"), d.get("creator_epoch"))


def parse_catalog(text: str) -> CatalogRows:
    """Validates header, rows and trailer count; empty, truncated or malformed text raises, never yields zero rows."""
    if text.endswith("\n"):
        text = text[:-1]
    lines = text.split("\n")
    if len(lines) < 2:
        raise CatalogUnreadable("no header and trailer")
    head = _obj(lines[0], "header")
    if head.get("type") != "cas_ref_catalog" or head.get("v") != 1:
        raise CatalogUnreadable("header is not cas_ref_catalog v1")
    trailer = _obj(lines[-1], "last line")
    if "kind" in trailer or set(trailer) != {"n"} or not isinstance(trailer["n"], int):
        raise CatalogUnreadable("no trailer: last line is not a row count")
    rows = []
    for i, line in enumerate(lines[1:-1]):
        d = _obj(line, f"row {i}")
        if d.get("kind") != "entry":
            raise CatalogUnreadable(f"row {i} is not an entry")
        row = _row(d, i)
        if rows and row.ns <= rows[-1].ns:
            raise CatalogUnreadable(f"row {i} namespace is not ascending")
        rows.append(row)
    if trailer["n"] != len(rows):
        raise CatalogUnreadable(f"trailer says {trailer['n']} rows, found {len(rows)}")
    return CatalogRows(tuple(rows))


def summary_line(rows: CatalogRows, tables: Optional[tuple] = None) -> str:
    c = rows.count_by_state()
    line = f"catalog rows after drain: live {c['live']}, creating {c['creating']}, removing {c['removing']}"
    if tables is not None:
        line += f" (user tables: {tables[0]} on server 1, {tables[1]} on server 2)"
    return line


def live_row_lines(rows: CatalogRows) -> list:
    live = [r for r in rows.rows if r.state == "live"]
    if not live:
        return []
    out = ["catalog rows left in state live (known open product defect: "
           "a CREATE interrupted after its namespace turned live leaves its row):"]
    for r in live[:MAX_LISTED]:
        out.append(f"  {r.ns} life {r.life} creator root {r.root} epoch n/a")
    if len(live) > MAX_LISTED:
        out.append(f"... and {len(live) - MAX_LISTED} more")
    return out


def unavailable_line(reason: str) -> str:
    return f"catalog rows after drain: n/a ({reason})"


def observe_after_drain(nodes: dict, run_dir: str, log_fn: Callable[[str], None],
                        reader: Optional[Callable] = None, tables: Optional[tuple] = None) -> None:
    """Reads the catalog through the first server that answers, saves the parsed text and logs the rows by state."""
    try:
        if reader is None:
            from soak import preserve
            reader = preserve.read_catalog_text
        text, reason = None, "no server"
        for _, node in sorted(nodes.items()):
            try:
                text = reader(node)
                break
            except Exception as e:   # noqa: BLE001
                reason = f"{type(e).__name__}: {str(e)[:200]}"
        if text is None:
            log_fn(unavailable_line(reason))
            return
        try:
            rows = parse_catalog(text)
        except CatalogUnreadable as e:
            log_fn(unavailable_line(f"unreadable catalog: {e}"))
            return
        with open(os.path.join(run_dir, EVIDENCE_FILE), "w") as f:
            f.write(text)
        log_fn(summary_line(rows, tables))
        for line in live_row_lines(rows):
            log_fn(line)
    except Exception as e:   # noqa: BLE001 -- informational: a failure here must not stop the end sequence
        try:
            log_fn(unavailable_line(f"observation failed: {type(e).__name__}: {str(e)[:200]}"))
        except Exception:   # noqa: BLE001
            pass
