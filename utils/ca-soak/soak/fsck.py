"""CA soak harness — fsck / cas-gc-dryrun invocation and output parsing.

`parse_fsck_summary` and `parse_dryrun` are pure functions (no I/O); they are unit-tested
independently of the running cluster.

`run_fsck` / `run_dryrun` invoke `clickhouse disks` (the applet form) via `docker exec`
against the read-only `ca_ro` disk so that the mutating capability probe is skipped.
Both functions return a dict that is safe to assert on in integration tests.
"""
import subprocess

#: Cap on the stderr excerpt quoted in a failure message.
STDERR_TAIL_CHARS = 600


#: How far INSIDE the subprocess budget the scan's own deadline is placed when `partial=True`.
#: `cas-fsck --timeout N --partial` prints the counts it accumulated before N; that printing only happens
#: if the process is still alive, so the subprocess budget must outlast N. The margin covers process
#: start-up, the final summary write, and the `--detail` row dump.
PARTIAL_MARGIN_S = 20


class FsckTimeout(RuntimeError):
    """The fsck/dryrun subprocess exceeded its timeout (an O(pool) scan crawling under load — B146/B154)."""


class FsckPartialScan(FsckTimeout):
    """A `--partial` scan stopped at its deadline and found nothing wrong in what it walked. Its counts are
    a lower bound, so it proves nothing: callers handle it as a timed-out scan (a skipped gate), never as
    a pass. `result` holds the parsed summary for a caller that only needs the lower bound."""

    def __init__(self, message: str, result: dict):
        super().__init__(message)
        self.result = result


class FsckOldFormat(ValueError):
    """The output carries a literal `NULL`. The product prints no pair for a value it did not measure, so a
    `NULL` comes from a build older than the one this harness reads. Rejected, not read as "not measured":
    mixing builds in one run must be an explicit choice, not a parser fallback."""


class FsckNotMeasured(RuntimeError):
    """A count the caller needs is absent from the result: the scan did not measure it. A missing key is
    not a zero, so the caller fails instead of reading one."""


class FsckUnavailable(RuntimeError):
    """The fsck/dryrun applet never ran: `docker exec` failed before producing a result (container not
    running, no such container, applet missing). Distinct from a nonzero exit WITH a summary line, which is
    the applet reporting findings, and from `FsckTimeout`. A caller must not read durability verdicts out of
    an unavailable probe."""


#: Summary counts for which `cas-fsck` itself exits nonzero (`stale_edge` included: it is a hard finding
#: whenever it is seen). A partial scan with any of these set is a failure, not a skip.
_FINDING_COUNTS = ("dangling", "chain_broken", "corrupted_runs", "lifeless_keys", "stale_edge")


def stderr_tail(stderr: str, limit: int = STDERR_TAIL_CHARS) -> str:
    """The last lines of `stderr`, at most `limit` characters, cut at a line boundary.

    The error is printed last; progress lines come first, so the head is the wrong end to quote. A
    leading `...` marks a cut.
    """
    text = stderr.strip()
    if len(text) <= limit:
        return text
    tail = text[-limit:]
    newline = tail.find("\n")
    if newline != -1:
        tail = tail[newline + 1:]
    return "..." + tail


class DryRunFailed(RuntimeError):
    """`cas-gc-dryrun` ran and exited nonzero: the product reported a problem (for example a GC snapshot it
    could not read or refused as corrupt). Unlike `FsckUnavailable` this is a failure of the run, not a
    skipped gate."""

    def __init__(self, message: str, exit_code: int, stderr_tail: str):
        super().__init__(message)
        self.exit_code = exit_code
        self.stderr_tail = stderr_tail


_DOCKER_EXEC_FAILURE_CODES = (125, 126, 127)
_DOCKER_EXEC_FAILURE_TEXTS = (
    "Error response from daemon", "No such container", "is not running", "executable file not found",
    "OCI runtime",
)


def _docker_exec_failed(returncode: int, stderr: str) -> bool:
    """True when `docker exec` itself failed, so the applet never ran."""
    return returncode in _DOCKER_EXEC_FAILURE_CODES or any(m in stderr for m in _DOCKER_EXEC_FAILURE_TEXTS)


# ---------------------------------------------------------------------------
# Pure parsers (unit-tested)
# ---------------------------------------------------------------------------

#: Harness name -> product name of the summary values the harness reads. The checks, the scenario cards and
#: the stored rows keep the harness names; only this table and `parse_fsck_summary` know the product's.
_HARNESS_NAMES = {
    "reachable": "blobs_reachable",
    "unreachable": "blobs_unreferenced",
    "pending_gc": "blobs_unreferenced_scheduled_for_deletion",
    "awaiting_gc": "blobs_awaiting_fold",
    "unaccounted": "blobs_unaccounted",
    "stale_edge": "blobs_with_stale_references",
    "stale_edge_superseded": "blobs_with_stale_references_superseded",
    "corrupted_runs": "gc_runs_corrupted",
    "chain_broken": "namespaces_chain_broken",
    "lifeless_keys": "keys_unparsable",
    "intent_current": "intents_current",
    "intent_replaced": "intents_replaced",
    "intent_body_gone": "intents_body_gone",
    "intent_malformed": "intents_malformed",
    "intent_unread": "checks_failed",
    "pending_without_intent": "blobs_pending_without_intent",
    "pending_intent_absent": "blobs_pending_intent_absent",
    "pending_token_rejected": "blobs_pending_token_rejected",
    "standing_present": "blobs_standing_present",
    "intents_verified": "is_intents_verified",
    "legacy_marker": "legacy_markers",
    "janitor_pending": "namespace_objects_pending_cleanup",
    "janitor_pending_bytes": "namespace_objects_pending_cleanup_stored_bytes",
    "janitor_pending_lives": "namespace_lives_pending_cleanup",
    "unchecked": "namespaces_unchecked",
    "referenced_logical_bytes": "blob_references_payload_bytes",
    "distinct_blobs": "blobs_referenced",
    "total_blob_refs": "blob_references",
    "partial": "is_partial",
}


def measured(result: dict, key: str) -> int:
    """`result[key]` of a count the scan measured; raises `FsckNotMeasured` when the key is absent."""
    value = result.get(key)
    if value is None:
        raise FsckNotMeasured(
            f"`{key}` is absent from the fsck result (status={result.get('status')!r} "
            f"first_failure_reason={result.get('first_failure_reason')!r} is_partial={result.get('partial')!r}): "
            "the scan did not measure it")
    return value


def _summary_value(text: str):
    """Digits an `int`, anything else (an enum label) the text. A literal `NULL` raises `FsckOldFormat`."""
    if text == "NULL":
        raise FsckOldFormat("`NULL` in a tool line: the product prints no pair for a value it did not measure; "
                            "this output is from an older build than the harness reads")
    try:
        return int(text)
    except ValueError:
        return text


def parse_fsck_summary(line: str) -> dict:
    """Parse the single summary line emitted by `clickhouse-disks cas-fsck`.

    The line is `name=value` pairs, led by the verdict::

        status=Ok first_failure_reason= is_partial=0 blobs_missing=N manifests_missing_or_mismatched=N ...

    The result holds every pair under its product name (`status`, `first_failure_reason` and enum labels as text,
    the rest `int`), plus the harness names of `_HARNESS_NAMES`. A value the scan did not measure has no
    pair, so its key is absent here too; read it with `measured`. Two harness values are derived:
    `dangling` is `blobs_missing + manifests_missing_or_mismatched`, and `physical_bytes` is
    `blobs_listed_stored_bytes + intents_stored_bytes`. A derived value is absent when a part is absent.
    On a partial scan `reason` is the `first_failure_reason`. A literal `NULL` raises `FsckOldFormat`.
    Unknown pairs are kept, so that future fields do not break the parser.
    """
    raw: dict = {}
    for tok in line.strip().split():
        if "=" in tok:
            key, value = tok.split("=", 1)
            raw[key] = _summary_value(value)

    out = dict(raw)
    for harness, product in _HARNESS_NAMES.items():
        if product in raw:
            out[harness] = raw[product]
    if "blobs_missing" in raw and "manifests_missing_or_mismatched" in raw:
        out["dangling"] = raw["blobs_missing"] + raw["manifests_missing_or_mismatched"]
    if "blobs_listed_stored_bytes" in raw and "intents_stored_bytes" in raw:
        out["physical_bytes"] = raw["blobs_listed_stored_bytes"] + raw["intents_stored_bytes"]
    if raw.get("is_partial"):
        out["reason"] = raw["first_failure_reason"]
    return out


def parse_fsck_row(row: dict) -> dict:
    """The harness view of one `SYSTEM CAS FSCK` row (JSON, product names): the same keys and derived
    values as `parse_fsck_summary`. A `null` is dropped, so an unmeasured column is absent as on the tool line."""
    return parse_fsck_summary(" ".join(f"{k}={v}" for k, v in row.items() if v is not None and k != "disk_name"))


def stale_edge_verdict(fsck_result: dict, *, detail: bool) -> tuple:
    """Decide whether an fsck result PROVES the `stale-edge` class is empty. Pure; the caller raises.

    A stale-edge blob carries only source edges naming manifests that no longer exist anywhere in the
    pool, so the matching `-1` can never fold: its in-degree is pinned above zero for good and the
    incremental GC will never reclaim it. It looks exactly like an `AwaitingGc` backlog, which is the
    label that used to hide it — so the soak asserts it, and `cas-fsck` itself does NOT: `CommandFsck`
    throws (nonzero exit) on `dangling`, `chain_broken`, `corrupted_runs`
    and `lifeless_keys`, but not on this class, which means the harness's existing `exit_code != 0` gate
    does not cover it at all. `stale_edge` is the ONLY `clean()` term left out of that set, and this
    function is the compensating half that licenses leaving it out.

    Returns `(verdict, message)` with verdict one of:

    ``absent``
        The result is no parsed fsck line: it has neither `stale_edge` nor `status`. FAIL CLOSED: a
        missing key is not a zero, it is the absence of an answer, and reading it as zero is how a check
        comes to pass while looking at nothing. On a parsed line (it has `status`) a missing `stale_edge`
        is the product's "not measured" and is judged below like any other unmeasured value.

    ``found``
        A positive count — a hard failure, not debris.

    ``clean``
        Either a `--detail` scan that counted zero, or a summary scan whose `unreachable` is zero. The
        second case is a genuine proof, not a shortcut: `runFsck` increments `report.unreachable` for
        EVERY present-but-unreferenced blob before classifying it (CasFsck.cpp, the `present_blobs`
        loop), and `StaleEdge` is one of those classifications — so `unreachable == 0` implies
        `stale_edge == 0` with no cross-check needed.

    ``unchecked``
        A SUMMARY scan with unreferenced blobs present. The stale-edge cross-check is gated on
        `detail` (it costs one LIST per namespace plus a GET per manifest body), so a
        summary line has no `stale_edge` or a structural one: never evidence, never reported as clean.
    """
    if "stale_edge" not in fsck_result and "status" not in fsck_result:
        return ("absent",
                "fsck result carries neither `stale_edge` nor `status`, so it is no line of this build's "
                "`cas-fsck` and the checkpoint cannot prove the class is empty. Failing CLOSED — a missing "
                "key is not zero.")
    value = fsck_result.get("stale_edge")    # `None`: the pair is absent, the product did not measure it
    # A positive count is checked BEFORE the partial gate below, deliberately: being partial weakens
    # proofs of ABSENCE, never evidence of PRESENCE. A stale edge the scan actually saw is a stale edge,
    # whether or not the walk finished.
    if detail and value:
        return ("found",
                f"fsck stale_edge = {value}: blob(s) whose every source edge names a manifest that "
                "no longer exists. Their in-degree can never reach zero, so the incremental GC can "
                "never reclaim them. This is a hard "
                "finding, not GC-pipeline debris.")
    if fsck_result.get("partial"):
        return ("unchecked",
                f"stale_edge was NOT checked: the scan is PARTIAL (reason: "
                f"{fsck_result.get('reason', 'unstated')}), so its counts are a lower bound over the "
                f"subset it walked. Neither `stale_edge == 0` nor `unreachable == 0` then says anything "
                f"about the pool — only about the prefix reached before the deadline.")
    if detail:
        if value is None:
            return ("unchecked",
                    "stale_edge is absent on a --detail scan: the product did not measure it (a scan "
                    "scoped to a namespace, or a manifest body it could not decode), so the class is not proven empty")
        return ("clean", "stale_edge == 0 on a --detail scan (cross-check ran)")
    if fsck_result.get("unreachable") == 0:
        return ("clean",
                "stale_edge == 0 implied: the summary counted zero unreferenced blobs, and every "
                "stale-edge blob is counted among them")
    return ("unchecked",
            f"stale_edge was NOT checked: this was a summary scan (the cross-check is --detail-gated) "
            f"and unreachable={fsck_result.get('unreachable')} > 0, so the printed stale_edge="
            f"{value} is not evidence")


def parse_dryrun(text: str) -> dict:
    """Parse the full stdout of `clickhouse-disks cas-gc-dryrun`.

    Expected format::

        blobs_previewed=N
        is_snapshot_adopted=0|1
        gc_shard=S [blobs_previewed=N] status=Ok|Failed reason_code=None|GCRunCorrupted [detail=<text>]
        <blob_state>\\t<object_key>\\t<stored_bytes>
        ...

    Returns ``{"blobs_previewed": N, "is_snapshot_adopted": 0|1, "shards": [{...}, ...],
    "entries": [{"blob_state": ..., "object_key": ..., "stored_bytes": ...}, ...]}``. The count comes from
    the header line; a shard is every `gc_shard=` line (a refused shard has no `blobs_previewed` key, `detail`
    is the rest of the line after ` detail=`); the entries are the TSV rows (any row with at least
    3 tab-separated fields).
    """
    count = None
    adopted = None
    shards: list[dict] = []
    entries: list[dict] = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("blobs_previewed="):
            count = int(line.split("=", 1)[1])
        elif line.startswith("is_snapshot_adopted="):
            adopted = int(line.split("=", 1)[1])
        elif line.startswith("gc_shard="):
            head, _, detail = line.partition(" detail=")
            shard = {k: _summary_value(v) for k, v in (tok.split("=", 1) for tok in head.split() if "=" in tok)}
            if detail:
                shard["detail"] = detail
            shards.append(shard)
        else:
            parts = line.split("\t")
            if len(parts) >= 3:
                entries.append({"blob_state": parts[0], "object_key": parts[1], "stored_bytes": int(parts[2])})
    if count is None:
        raise FsckNotMeasured("cas-gc-dryrun printed no `blobs_previewed=` header line, so the preview count is unknown")
    return {"blobs_previewed": count, "is_snapshot_adopted": adopted, "shards": shards, "entries": entries}


# ---------------------------------------------------------------------------
# Docker-exec wrappers (integration; unit tests mock these or skip them)
# ---------------------------------------------------------------------------

# The binary in the container is mounted as /usr/bin/clickhouse and provides the
# `clickhouse disks` applet (NOT `clickhouse-disks`).  The disk definitions live in
# /etc/clickhouse-server/config.d/storage_conf.xml which is auto-loaded via the
# standard config directory, so --config-file is not normally required — but we pass
# it explicitly to be defensive about non-standard container entrypoints.
_CLICKHOUSE_DISKS = [
    "clickhouse", "disks",
    # Standalone fsck-only config (the ca_ro read-only disk lives here, NOT in the server's
    # config.d — see configs/fsck_only_ca.xml). A ca_ro disk over the same pool in the SERVER config
    # breaks table load on restart with UNKNOWN_DISK (ROADMAP "Read-only fsck shadow disk breaks table
    # load on restart"; confirmed on the RustFS stand 2026-07-06). Every compose that runs fsck must
    # mount its fsck_only_*.xml at this path.
    "--config-file", "/etc/clickhouse-server/fsck-only.xml",
]


def run_fsck(container: str, disk: str = "ca_ro", detail: bool = True,
             timeout_s: float = 600.0, partial: bool = False) -> dict:
    """Run `clickhouse disks --disk <disk> --query "cas-fsck [--detail]"` in the container.

    Uses the read-only disk (``ca_ro`` by default) so the mutating capability probe is
    skipped.  ``cas-fsck`` exits nonzero when ``dangling > 0`` (invariant INV-NO-LOSS).

    Returns a dict with:
    - all fields from the summary line (``reachable``, ``dangling``, ``unreachable``, …)
    - ``exit_code``  — raw process return code
    - ``stdout`` / ``stderr``  — raw strings for diagnostic logging
    - ``detail`` (when ``detail=True``) — list of per-object dicts
      ``{"class": …, "key": …, "size": …}``

    Raises ``FsckPartialScan`` (a ``FsckTimeout``) if a ``partial`` scan stopped at its deadline without
    findings, whatever its exit code; a partial scan WITH findings is returned like a complete one.

    Raises ``FsckUnavailable`` if the applet produced no result (``docker exec`` refused, container not
    running, applet missing) and ``FsckTimeout`` if the subprocess does not complete within ``timeout_s`` seconds
    (an O(pool) scan can take 40+ minutes under load — B146/B154).  ``subprocess.run``
    kills the child process automatically on ``TimeoutExpired`` in Python 3.x.
    """
    query = "cas-fsck --detail" if detail else "cas-fsck"
    if partial:
        # Put the scan's own deadline strictly INSIDE the subprocess budget. Until 2026-07-26 these two
        # were inverted -- subprocess 180s, product default 600s -- so the process was always killed
        # before it could print anything, and `--partial` was unreachable from this harness. That
        # inversion cost 4 of 39 checkpoints their entire fsck gate in the 4h Part B soak.
        scan_budget = max(int(timeout_s) - PARTIAL_MARGIN_S, 1)
        query += f" --timeout {scan_budget} --partial"
    cmd = [
        "docker", "exec", container,
        *_CLICKHOUSE_DISKS,
        "--disk", disk,
        "--query", query,
    ]
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout_s)
    except subprocess.TimeoutExpired:
        raise FsckTimeout(f"cas-fsck (detail={detail}) exceeded {timeout_s}s on {container}")

    # The summary line starts with the verdict, "status="; find the first such line.
    summary_line = next(
        (ln for ln in p.stdout.splitlines() if ln.startswith("status=")), ""
    )
    if not summary_line:
        raise FsckUnavailable(
            f"cas-fsck (detail={detail}) produced no summary on {container}: exit={p.returncode} "
            f"stderr={stderr_tail(p.stderr)!r}")
    res = parse_fsck_summary(summary_line) if summary_line else {}
    res["exit_code"] = p.returncode
    res["stdout"] = p.stdout
    res["stderr"] = p.stderr

    # Exit 0 and exit != 0 (`TIMEOUT_EXCEEDED`) both reach here for a truncated scan; either way the
    # counts say nothing about the unwalked part of the pool.
    if res.get("partial") and not any(res.get(k) for k in _FINDING_COUNTS):
        raise FsckPartialScan(
            f"cas-fsck (detail={detail}) scan was cut short on {container} (is_partial=1 "
            f"first_failure_reason={res['reason']!r}): exit={p.returncode} stderr={stderr_tail(p.stderr)!r}", res)

    if detail:
        # Detail rows: TSV with the object class in column 0. pending-gc / awaiting-gc are the
        # intent / body-delete / intent-delete deletion pipeline mid-flight (expected); unaccounted = outside the GC view;
        # stale-edge = every source edge on the blob names a manifest that no longer exists, so its
        # in-degree can never reach zero and the incremental GC can never reclaim it (a hard finding,
        # NOT pipeline backlog).
        #
        # This whitelist is a KNOWN HAZARD, not a nicety: a class the product emits but this list omits
        # is dropped SILENTLY, so the harness under-reports exactly the objects a new fsck class was
        # added to surface. That is how `awaiting-gc` objects sat mislabelled as B140 M-F debris for
        # months. Whenever `FsckClass` gains a member, extend this tuple in the same change — and note
        # the parser below now warns rather than discarding an unknown class outright.
        # `corrupted-run` was added to `FsckClass` without this tuple being extended, so every such row
        # was being dropped here — the exact hazard the paragraph above describes. Added 2026-07-26.
        # A dropped row is not merely unreported: `run.py`'s dryrun-subset check reads a dryrun key it
        # cannot find in `detail` as "already deleted, tolerated".
        # Mirrors the `switch` over `Cas::FsckClass` in `programs/disks/CommandFsck.cpp`. The generation 4
        # intent classes (`intent-*`, `pending-*`, `standing-present`, `legacy-marker`) are listed only
        # with `--detail` (the intent ones only with `--verify-intents`); `chain-broken`, `unchecked`,
        # `lifeless-key` and `janitor-pending` were missing here before 2026-11.
        known_classes = (
            "reachable", "dangling", "unreachable", "pending-gc", "awaiting-gc", "unaccounted",
            "stale-edge", "corrupted-run", "chain-broken", "unchecked", "lifeless-key", "janitor-pending",
            "intent-current", "intent-replaced", "intent-body-gone", "intent-malformed", "intent-unread",
            "pending-without-intent", "pending-intent-absent", "pending-token-rejected",
            "standing-present", "legacy-marker",
        )
        detail_rows: list[dict] = []
        unknown_classes: set[str] = set()
        for ln in p.stdout.splitlines():
            parts = ln.split("\t")
            if len(parts) >= 3 and parts[0] not in known_classes and parts[0].islower() \
                    and " " not in parts[0] and parts[2].isdigit():
                unknown_classes.add(parts[0])
            if len(parts) >= 3 and parts[0] in known_classes:
                detail_rows.append(
                    {"class": parts[0], "key": parts[1], "size": int(parts[2])}
                )
        res["detail"] = detail_rows
        # Never silently drop a class the product knows about and this parser does not.
        if unknown_classes:
            res["unknown_detail_classes"] = sorted(unknown_classes)

    return res


def run_dryrun(container: str, disk: str = "ca_ro", timeout_s: float = 600.0) -> dict:
    """Run `clickhouse disks --disk <disk> --query cas-gc-dryrun` in the container.

    Returns the parsed output of `parse_dryrun`.

    Raises ``FsckUnavailable`` if the applet never ran (``docker exec`` refused, container not running,
    applet missing), ``DryRunFailed`` if it ran and exited nonzero (even after printing a preview), and
    ``FsckTimeout`` if the subprocess does not complete within ``timeout_s`` seconds
    (an O(pool) scan can take 40+ minutes under load — B146/B154).
    """
    cmd = [
        "docker", "exec", container,
        *_CLICKHOUSE_DISKS,
        "--disk", disk,
        "--query", "cas-gc-dryrun",
    ]
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout_s)
    except subprocess.TimeoutExpired:
        raise FsckTimeout(f"cas-gc-dryrun exceeded {timeout_s}s on {container}")
    if p.returncode != 0:
        tail = stderr_tail(p.stderr)
        if _docker_exec_failed(p.returncode, p.stderr):
            raise FsckUnavailable(f"cas-gc-dryrun did not run on {container}: exit={p.returncode} stderr={tail!r}")
        raise DryRunFailed(f"cas-gc-dryrun failed on {container}: exit={p.returncode} stderr={tail!r}",
                           exit_code=p.returncode, stderr_tail=tail)
    result = parse_dryrun(p.stdout)
    result["exit_code"] = p.returncode
    result["stdout"] = p.stdout
    result["stderr"] = p.stderr
    return result
