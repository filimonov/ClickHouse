"""S06 wide part + S07 manifest cap fail-closed (RETIRED) + S08 thousands of parts (P0).

These three cards exercise the part-manifest write path and the per-table ref/manifest objects that
name every part. The relevant fail-closed caps live in `Core/CasBuild.cpp::stageManifest`
(`CasBuild.cpp:43-46`):

    kMaxManifestEntries        = 1048576       (1M manifest entries)
    kMaxManifestEncodedBytes   = 256 MiB
    kMaxManifestInlineBytesTotal = 16 MiB
    kMaxLargestInlineEntryBytes  = 1 MiB

(The old `root_shards`-era `manifest_soft_limit` soft cap and its `CasStore::mutateShard`
`LOG_WARNING` were removed along with the `root_shards` knob; the four `kMaxManifest*` constants above
are the only live fail-closed caps on manifest size today.)

S07 is RETIRED: its `run` returns a skipped verdict. The caps are not reachable by a user (SQL, settings,
operator actions), and a soak card corners the system only by user-reachable means, so the caps are
covered by unit tests in `src/Disks/tests/gtest_cas_part_write.cpp` and `gtest_cas_part_manifest_format.cpp`.
The old probe stays below as `_retired_probe` for reference.

S06 proves a very wide part stays under the manifest hard cap (or fails early with `LIMIT_EXCEEDED`)
and that a column-subset read does not fetch every blob. S08 creates many
small parts fast and checks per-life ref-object CAS contention stays bounded (refs now live as
`_log`/`_snap` objects under `cas/ns/stream/<life-id>/`, not a fixed-fanout `root_shards` shard set).
"""

import time

from ..framework import cluster_boot, observe, sql
from ..framework.base import Scenario, register
from ..framework.report import Verdict
from . import _common

MIB = 1024 * 1024

# Hard caps enforced fail-closed in stageManifest (src/.../Core/CasBuild.cpp). Mirrored here only for
# verdict thresholds / observations — the server is the authority.
K_MAX_MANIFEST_ENTRIES = 1048576
K_MAX_MANIFEST_ENCODED_BYTES = 256 * MIB
K_MAX_MANIFEST_INLINE_TOTAL = 16 * MIB
K_MAX_LARGEST_INLINE_ENTRY = 1 * MIB

# `root_shards` (a small, config-bounded root-manifest shard fan-out) was removed: refs for a table
# now live as one `_log` object per ref-publish CAS plus occasional `_snap` objects
# (`CasLayout.h::refLogKey`/`refSnapshotKey`, under `cas/ns/stream/<life-id>/`), so the live ref-object count
# scales with the number of ref-publish operations rather than a fixed shard count. There is no tight
# a-priori bound any more, so S08 checks only a generous per-insert sanity ceiling below (catches a
# runaway/leak, not a small architectural fan-out limit).
REF_OBJECTS_SANITY_MULTIPLIER = 4


# ---------------------------------------------------------------------------
# Local helpers
# ---------------------------------------------------------------------------

WIDE_PARSER_SETTINGS = {"max_query_size": 100 * 1024 * 1024,
                        "max_ast_elements": 5_000_000, "max_expanded_ast_elements": 5_000_000}


def _wide_columns(n_cols, *, key="k", col_type="UInt32"):
    """Column-list SQL for a wide table: a key column plus `n_cols` data columns c0..c{n-1}."""
    cols = [f"{key} UInt64"]
    cols += [f"c{i} {col_type}" for i in range(n_cols)]
    return ", ".join(cols)


def _wide_select(n_cols, *, rows, base=0):
    """A deterministic SELECT producing `rows` rows over `n_cols` columns (c_i = number + i)."""
    exprs = [f"{base} + number AS k"]
    exprs += [f"toUInt32(number + {i}) AS c{i}" for i in range(n_cols)]
    return f"SELECT {', '.join(exprs)} FROM numbers({rows})"


def _manifests_shape():
    """Best-effort {_manifests:{objects,bytes}, refs:{objects,bytes}, _ok} from the pool shape.
    `refs` is the live per-table immutable ref-stream subtree (`_log|_snap`); the old
    `roots` bucket (bare top-level `roots/<srid>/`) is a mount-safety precondition subtree only,
    not where ref data lives, since the `root_shards` shard-fanout placement was removed."""
    shape = observe.pool_shape(timeout_s=120)
    if not shape.get("_ok"):
        return {"_ok": False}
    return {"_ok": True,
            "_manifests": shape.get("_manifests"),
            "refs": shape.get("refs"),
            "_total": shape.get("_total")}


@register
class S06(Scenario):
    name = "S06"
    title = "10000-column wide part"
    priority = "P0"
    param_table = {
        # dev keeps it fast: 1000 columns is wide enough to stress manifest encode/decode without a
        # multi-minute insert. ci/full push toward the spec's 10000.
        "dev": {"n_cols": 1000, "block_rows": 200, "subset_cols": 8},
        "ci": {"n_cols": 5000, "block_rows": 500, "subset_cols": 8},
        "full": {"n_cols": 10000, "block_rows": 2000, "subset_cols": 8},
    }

    def run(self, ctx, result):
        cl = ctx.cluster
        p = ctx.params
        n_cols = int(p["n_cols"])
        block_rows = int(p["block_rows"])
        subset_cols = int(p["subset_cols"])
        table = "s06_wide"
        result.observations["n_cols"] = n_cols
        result.observations["block_rows"] = block_rows
        ctx.log(f"S06: wide table with {n_cols} data columns, Wide parts, {block_rows}-row block")

        cols = _wide_columns(n_cols)
        for n in cl.nodes():
            sql.create_ca_table(n, table, columns=cols, order_by="k", wide=True,
                                client_settings=WIDE_PARSER_SETTINGS)

        counters = _common.counters_window(ctx)
        committed = True
        limit_exceeded = False
        t0 = time.monotonic()
        try:
            # A 10000-column SELECT is a ~260 KB SQL string — over the 256 KB default
            # `max_query_size`, so raise it or the wide INSERT is rejected with SYNTAX_ERROR
            # (code 62) BEFORE the CAS write path, never reaching the manifest-cap test under
            # scrutiny (campaign 2026-07-05: full scale failed exactly here).
            # A 10000-column INSERT also blows the AST-size limits (max_ast_elements default 50000,
            # ~5 nodes/column). Raise query-size AND both AST caps so the SQL reaches the CAS write
            # path (this is the wide-part/manifest test, not a parser-limits test).
            wide_q = {"max_query_size": 100 * 1024 * 1024,
                      "max_ast_elements": 5_000_000, "max_expanded_ast_elements": 5_000_000}
            # One row first (smallest possible Wide part), then a larger block.
            sql.insert_values(cl.node1, table, _wide_select(n_cols, rows=1, base=0), timeout=1200,
                              settings=wide_q)
            sql.insert_values(cl.node1, table, _wide_select(n_cols, rows=block_rows, base=1000),
                              timeout=2400, settings=wide_q)
            cl.node1.command(f"OPTIMIZE TABLE {table} FINAL", timeout=2400)
        except Exception as e:
            msg = str(e)
            committed = False
            # The fail-closed cap throws LIMIT_EXCEEDED (code 277).
            limit_exceeded = ("LIMIT_EXCEEDED" in msg) or ("Code: 277" in msg) or ("exceeds cap" in msg)
            result.observations["s06_insert_error"] = msg[:2000]
            ctx.log(f"S06: write path raised (limit_exceeded={limit_exceeded}): {msg[:200]}")
        insert_s = time.monotonic() - t0
        result.timings["s06_write_s"] = round(insert_s, 1)

        delta = counters().get("_total", {})
        result.observations["s06_counters"] = delta
        result.observations["s06_CasBlobPut"] = observe.request_count(delta, "blob", "put", "ok")
        result.observations["s06_CasRootCas"] = observe.request_count(delta, "ref", "compare_and_swap")
        result.observations["s06_CasRootCasConflict"] = observe.request_count(delta, "ref", "compare_and_swap", "conflict")

        # Encoded manifest size + inline-entry total, observed from the physical pool (_manifests).
        mshape = _manifests_shape()
        result.observations["s06_pool_manifests"] = mshape
        man_bytes = None
        if mshape.get("_ok") and mshape.get("_manifests"):
            man_objs = mshape["_manifests"]["objects"]
            man_total_bytes = mshape["_manifests"]["bytes"]
            # A single committed wide part publishes one part-manifest body; with the 1-row + block
            # parts merged by OPTIMIZE FINAL there may be a few manifest objects, so report the mean as
            # a proxy for the largest encoded manifest (exact per-object sizing needs an fsck detail).
            man_bytes = (man_total_bytes // man_objs) if man_objs else 0
            result.observations["s06_manifest_mean_encoded_bytes"] = man_bytes
            result.observations["s06_manifest_objects"] = man_objs

        # No product emitter exists for a manifest soft limit (no ProfileEvent, no `CasStore` text-log
        # line), so there is no verdict; the manifest-size verdict below is the only size gate.
        result.observations["s06_root_soft_limit_warnings"] = "not checkable: no emitter in the product"

        # --- Verdict: commit under cap, OR early fail-closed -----------------------------
        if committed:
            ok_under_cap = (man_bytes is None) or (man_bytes < K_MAX_MANIFEST_ENCODED_BYTES)
            result.add(Verdict.check(
                "wide part outcome", "commit < manifest hard cap OR LIMIT_EXCEEDED",
                f"committed; mean encoded manifest ~{(man_bytes or 0)/MIB:.3f} MiB", ok_under_cap,
                "" if ok_under_cap else f"manifest >= hard cap {K_MAX_MANIFEST_ENCODED_BYTES/MIB:.0f} MiB "
                                        "but the write still committed — cap not enforced?"))
            # Correctness oracle: both replicas agree on the data.
            _common.assert_replicas_agree(result, cl, sql.table_checksum_query(table))
        elif limit_exceeded:
            result.add(Verdict.check(
                "wide part outcome", "commit < manifest hard cap OR LIMIT_EXCEEDED",
                "failed-closed with LIMIT_EXCEEDED", True,
                "part exceeded a manifest cap and failed early — acceptable per S06"))
        else:
            result.add(Verdict.check(
                "wide part outcome", "commit < manifest hard cap OR LIMIT_EXCEEDED",
                "failed with a NON-cap error", False,
                "write failed but not with LIMIT_EXCEEDED — unexpected; see s06_insert_error"))
            result.note_anomaly("S06 wide-part write failed without a manifest-cap LIMIT_EXCEEDED")

        # --- Verdict: column-subset read does not fetch every blob -----------------------
        if committed:
            # Scan a small subset of columns, then all columns; the subset's `DiskS3GetObject` must be far
            # below the all-column scan (a Wide part has one blob body per column .bin).
            cl.node1.command("SYSTEM DROP MARK CACHE")
            cl.node1.command("SYSTEM DROP UNCOMPRESSED CACHE")
            sub_cols = ", ".join(f"c{i}" for i in range(subset_cols))
            cw = _common.counters_window(ctx)
            try:
                cl.node1.query(
                    f"SELECT sum(cityHash64({sub_cols})) FROM {table} "
                    f"SETTINGS max_threads=1 FORMAT TabSeparated")
            except Exception as e:
                ctx.log(f"S06: subset scan raised: {e}")
            sub_delta = cw().get("_total", {})
            # `DiskS3GetObject`, not `cas_requests_total` blob gets: column `.bin` data is read by the
            # object-storage disk through `ReadBufferFromFileView` over `object_storage->readObject`, with
            # the envelope skipped by a start offset the manifest supplies. The instrumented CAS backend
            # is not on that path, so the family's blob `get` cells stay flat on a column read and cannot
            # express this verdict. Measured 2026-08-31 on 300 columns: subset of 8 moved
            # `DiskS3GetObject` by 17 and the all-column scan by 602 (ratio 0.028 against a column
            # ratio of 0.027).
            subset_gets = sub_delta.get("DiskS3GetObject", 0)

            # The write phase already warmed ch1's retained part-folder view cache, and any `getView`
            # call inside a query re-warms it for the rest of that SAME query too — the retained-hit
            # counter cannot tell "warm from the write phase" from "warm from earlier in this scan".
            # Measured directly: a bare `docker restart` of ch1 (data preserved, in-process state
            # cleared) still left the tagged scan's own `CASPartFolderCacheHits` nonzero, because the
            # scan's own first column access re-populates the cache for the following 999. Retention
            # is gated by `cas_part_folder_cache_bytes`, a disk construction-time setting
            # (`CachedPartFolderAccess::CacheParams`) that `SYSTEM RELOAD CONFIG` does not apply to a
            # running CAS disk (`docs/superpowers/cas/BACKLOG/operability-and-introspection.md`
            # {#cas-settings-not-reloadable-silently}), so disabling it needs a fresh disk object built
            # from a different config, not just a fresh process. `render_tuned_config` renders that
            # config (gitignored, not the tracked `storage_conf_ch1.xml`) and `docker compose -f
            # docker-compose-tuned.yml up -d ch1` recreates ONLY ch1 with it — never `down`/`down -v`,
            # so RustFS, ch2 and the pool are untouched and the wide part written above survives.
            # `CASPartFolderCacheHits == 0` on the scan's own query_log row is then a real fence: no
            # `getView` call, first column or last, can be served from a retained view. The manifest
            # reads this forces still pay no HEAD (the decode cache is keyed by id and a hit is served
            # without a request) — that is the verdict this swap makes meaningful. Measured this swap
            # does not perturb `DiskS3GetObject` (2002 for 1000 columns both with and without
            # retention): disabling view retention changes how a column's layout is resolved, not how
            # its blob is read. ch1 swaps back to the untuned config right after the scan so the
            # fsck/GC checks below run under the same configuration as the rest of the suite. The cache
            # hits are attributed to the scan through its own query_log row. Manifest HEADs are read from
            # the server-wide `cas_requests_total` delta of the scan's window, because the family is not in
            # `query_log`: the orphan sweep and fsck legitimately HEAD manifest keys, so a background round
            # overlapping the window fails the verdict visibly. A missing row is a harness failure, not a
            # pass.
            ctx.log("S06: swapping ch1 to cas_part_folder_cache_bytes=0 (RustFS/ch2 untouched) so no "
                    "getView call in the tagged scan can be served from a retained view")
            cluster_boot.render_tuned_config({"cas_part_folder_cache_bytes": "0"})
            swap_rc = cluster_boot.compose_run("tuned", "up", "-d", "ch1", log_fn=ctx.log)
            swapped_healthy = cluster_boot.wait_healthy(cl, timeout_s=90, log_fn=ctx.log)
            if swap_rc != 0 or not swapped_healthy:
                raise RuntimeError(f"S06: ch1 did not come back healthy under the tuned config (rc={swap_rc})")

            cl.node1.command("SYSTEM DROP MARK CACHE")
            cl.node1.command("SYSTEM DROP UNCOMPRESSED CACHE")
            scan_comment = f"s06_allcol_scan_{ctx.timestamp}"
            cw2 = _common.counters_window(ctx)
            try:
                cl.node1.query(
                    f"SELECT sum(cityHash64(*)) FROM {table} "
                    f"SETTINGS max_threads=1, log_comment='{scan_comment}' FORMAT TabSeparated")
            except Exception as e:
                ctx.log(f"S06: all-column scan raised: {e}")
            all_delta = cw2().get("_total", {})
            all_gets = all_delta.get("DiskS3GetObject", 0)

            cl.node1.command("SYSTEM FLUSH LOGS")
            scan_row = cl.node1.query(
                "SELECT ProfileEvents['CASPartFolderCacheHits'] "
                "FROM system.query_log "
                f"WHERE log_comment = '{scan_comment}' AND type = 'QueryFinish' "
                "ORDER BY event_time_microseconds DESC LIMIT 1 FORMAT TabSeparated").strip()
            if scan_row == "":
                raise RuntimeError(f"S06: no QueryFinish row for log_comment={scan_comment!r} in system.query_log")
            scan_manifest_heads = observe.request_count(all_delta, "manifest", "head")
            scan_view_hits = int(scan_row)

            ctx.log("S06: swapping ch1 back to the untuned config")
            revert_rc = cluster_boot.compose_run(self.compose_variant, "up", "-d", "ch1", log_fn=ctx.log)
            reverted_healthy = cluster_boot.wait_healthy(cl, timeout_s=90, log_fn=ctx.log)
            if revert_rc != 0 or not reverted_healthy:
                raise RuntimeError(
                    f"S06: ch1 did not come back healthy after reverting the tuned config (rc={revert_rc})")

            result.observations["s06_allcol_manifest_head_calls"] = scan_manifest_heads
            result.observations["s06_allcol_CASPartFolderCacheHits"] = scan_view_hits
            result.add(Verdict.check(
                "scan rebuilds views (path fence)",
                "CASPartFolderCacheHits == 0 for the all-column scan (no warm view served)",
                f"CASPartFolderCacheHits={scan_view_hits}", scan_view_hits == 0,
                "" if scan_view_hits == 0
                else "the tagged scan served a warm retained view — it never reached readManifestShared, "
                     "so the manifest-HEAD verdict below cannot distinguish the id-keyed reader from the "
                     "old one"))
            result.add(Verdict.check(
                "scan issues no manifest HEAD",
                "cas_requests_total manifest head calls == 0 in the all-column scan window",
                f"manifest_head_calls={scan_manifest_heads}", scan_manifest_heads == 0,
                "" if scan_manifest_heads == 0
                else "a read-only scan issued manifest HEADs: a decode-cache hit is not being served without a request"))

            result.observations["s06_subset_DiskS3GetObject"] = subset_gets
            result.observations["s06_allcol_DiskS3GetObject"] = all_gets
            result.observations["s06_subset_cols"] = subset_cols
            if all_gets > 0 and subset_gets >= 0:
                # subset reads ~subset_cols of n_cols column blobs -> must be well below the all-scan.
                ok = subset_gets < max(1, all_gets // 2)
                result.add(Verdict.check(
                    "column-subset avoids full fetch",
                    f"subset DiskS3GetObject << all-column ({subset_cols}/{n_cols} cols)",
                    f"subset={subset_gets} all={all_gets}", ok,
                    "" if ok else "a few-column SELECT fetched ~as many blobs as an all-column scan"))
            elif all_gets == 0:
                # Caches/inline may serve the read entirely from metadata; record honestly.
                result.add(Verdict.inconclusive(
                    "column-subset avoids full fetch", "subset << all-column",
                    "all-column scan issued 0 DiskS3GetObject — the read was served locally, so "
                    "there are no fetches to compare; drop the disk cache before rerunning"))

        _common.standard_end(ctx, result, [table])


@register
class S07(Scenario):
    name = "S07"
    title = "manifest cap fail-closed (retired)"
    priority = "P0"
    expect_exception = True
    param_table = {
        # Best-effort: a very wide table to approach (but realistically not reach) the 1M-entry cap.
        # A Wide part has roughly one manifest entry per column file (.bin/.mrk per column + a few
        # part-level files), so even 20000 columns is ~tens of thousands of entries — three orders of
        # magnitude below kMaxManifestEntries. The cap is honestly NOT reachable via dev SQL.
        "dev": {"n_cols": 2000, "block_rows": 50, "n_idx": 24, "idx_rows": 1000000},
        "ci": {"n_cols": 10000, "block_rows": 100, "n_idx": 24, "idx_rows": 1000000},
        "full": {"n_cols": 20000, "block_rows": 200, "n_idx": 32, "idx_rows": 1000000},
    }

    def _inline_total_probe(self, ctx, result, cl, n_idx, rows):
        """Trip `kMaxManifestInlineBytesTotal` (16 MiB, `CasPartWriteTxn.cpp` `stageManifest`) by SQL.

        Every part file except `.bin`/`.mrk*`/`primary.idx` is an inline candidate
        (`partFileMustStayBlob`, `ContentAddressedTransaction.cpp:67`), and a skip-index file
        `skp_idx_*.idx` of a bloom filter is hundreds of KiB to ~1 MiB. `n_idx` of them in one part sum
        past 16 MiB while each stays under the per-entry bound (1 MiB; a larger file spills to a blob,
        `ContentAddressedTransaction.cpp:993`, so the per-entry cap itself cannot fire).
        """
        table = "s07_inlinecap"
        cols = ", ".join(f"c{i} UInt64" for i in range(n_idx))
        idx = ", ".join(f"INDEX ix{i} c{i} TYPE bloom_filter(0.025) GRANULARITY 1" for i in range(n_idx))
        for n in cl.nodes():
            sql.create_ca_table(n, table, columns=f"k UInt64, {cols}, {idx}", order_by="k", wide=True)
        sel = ", ".join(f"cityHash64(number, {i}) AS c{i}" for i in range(n_idx))
        failed_msg = None
        try:
            cl.node1.command(
                f"INSERT INTO {table} SELECT number AS k, {sel} FROM numbers({rows})",
                settings={"max_insert_block_size": rows * 2, "min_insert_block_size_rows": rows * 2,
                          "min_insert_block_size_bytes": 1 << 40, "max_block_size": rows * 2,
                          "max_threads": 1, "max_insert_threads": 1}, timeout=1800)
        except Exception as e:
            failed_msg = str(e)
        result.observations["s07_inline_probe"] = {"n_idx": n_idx, "rows": rows, "error": (failed_msg or "")[:600]}
        if failed_msg is not None:
            capped = "total inline" in failed_msg and "exceeds cap" in failed_msg
            result.add(Verdict.check(
                "inline-total manifest cap fail-closed",
                "INSERT refused with LIMIT_EXCEEDED `total inline ... exceeds cap 16777216` (before any ref)",
                "LIMIT_EXCEEDED thrown" if capped else "a NON-cap error", capped,
                "" if capped else f"expected the inline-total cap, got: {failed_msg[:400]}"))
            counts = [n.query(f"SELECT count() FROM {table}").strip() for n in cl.nodes()]
            result.add(Verdict.check(
                "rejected insert leaves no visible part", "0 rows on every replica", counts,
                all(c == "0" for c in counts)))
        else:
            sizes = cl.node1.query(
                f"SELECT sum(data_compressed_bytes) FROM system.data_skipping_indices WHERE table='{table}'").strip()
            result.observations["s07_inline_probe"]["skip_index_bytes"] = sizes
            result.add(Verdict.inconclusive(
                "inline-total manifest cap fail-closed", "LIMIT_EXCEEDED",
                f"the insert committed: {n_idx} bloom indexes over {rows} rows hold {sizes} bytes of skip-index "
                f"files, yet the part's manifest stayed ~93 KB (server log: `Sending part ... by relink ..., "
                f"manifest payload 93400 bytes`), so those files are blobs, not inline entries. No SQL shape "
                f"puts 16 MiB inline: the cap needs a lowering failpoint (see the S07 backlog note)."))

    RETIRED_REASON = (
        "retired: the manifest caps cannot be reached by a user (SQL, settings, operator actions); unit tests cover the caps on encoded bytes, record line length and manifest ordinal: CASPartWriteTxn.StageManifestOrdinalCap, CASPartWriteTxn.ManifestCapEncodedBytesJustUnderStagesSuccessfully, CASPartWriteTxn.ManifestCapEncodedBytesOverThrowsBeforeBodyWrite, CASPartWriteTxn.StageManifestRejectsOversizedEntryRecordBeforeBodyWrite, CASPartManifestFormat.EncodeEnforcesEntryRecordLineCap, CASPartManifestFormat.EncodeEnforcesDescriptorLineCap")

    def run(self, ctx, result):
        result.add(Verdict.skipped("manifest cap fail-closed", self.RETIRED_REASON))

    def _retired_probe(self, ctx, result):
        cl = ctx.cluster
        p = ctx.params
        n_cols = int(p["n_cols"])
        block_rows = int(p["block_rows"])
        table = "s07_capwide"
        result.observations["n_cols"] = n_cols
        result.observations["caps"] = {
            "kMaxManifestEntries": K_MAX_MANIFEST_ENTRIES,
            "kMaxManifestEncodedBytes": K_MAX_MANIFEST_ENCODED_BYTES,
            "kMaxManifestInlineBytesTotal": K_MAX_MANIFEST_INLINE_TOTAL,
            "kMaxLargestInlineEntryBytes": K_MAX_LARGEST_INLINE_ENTRY,
        }
        ctx.log(f"S07: best-effort manifest-cap probe with {n_cols} columns (caps are 3+ orders of "
                f"magnitude above dev SQL reach)")

        self._inline_total_probe(ctx, result, cl, int(p["n_idx"]), int(p["idx_rows"]))

        cols = _wide_columns(n_cols)
        for n in cl.nodes():
            sql.create_ca_table(n, table, columns=cols, order_by="k", wide=True,
                                client_settings=WIDE_PARSER_SETTINGS)

        counters = _common.counters_window(ctx)
        triggered = False
        limit_exceeded = False
        non_cap_error = None
        try:
            sql.insert_values(cl.node1, table, _wide_select(n_cols, rows=block_rows, base=0),
                              settings=WIDE_PARSER_SETTINGS,
                              timeout=2400)
            cl.node1.command(f"OPTIMIZE TABLE {table} FINAL", timeout=2400)
        except Exception as e:
            msg = str(e)
            triggered = True
            limit_exceeded = ("LIMIT_EXCEEDED" in msg) or ("Code: 277" in msg) or ("exceeds cap" in msg)
            if not limit_exceeded:
                non_cap_error = msg[:2000]
            result.observations["s07_error"] = msg[:2000]
            ctx.log(f"S07: write raised (limit_exceeded={limit_exceeded}): {msg[:200]}")

        delta = counters().get("_total", {})
        result.observations["s07_counters"] = delta

        if triggered and limit_exceeded:
            # The cap was actually reached and threw — the positive negative-test outcome.
            result.add(Verdict.check(
                "manifest cap fail-closed", "LIMIT_EXCEEDED before any owner transition",
                "LIMIT_EXCEEDED thrown", True))
        elif triggered and not limit_exceeded:
            result.add(Verdict.check(
                "manifest cap fail-closed", "LIMIT_EXCEEDED",
                "write failed with a NON-cap error", False,
                f"expected LIMIT_EXCEEDED, got a different error: {non_cap_error}"))
            result.note_anomaly("S07 write failed but not with a manifest-cap LIMIT_EXCEEDED")
        else:
            # kMaxManifestEntries (1048576) needs ~500k Wide columns; kMaxLargestInlineEntryBytes cannot
            # fire (INLINE_CAP == the cap, larger files spill to a blob). Recorded, not a verdict: the
            # inline-total probe above is the cap this card trips; the entry cap needs a test hook.
            result.observations["s07_entry_cap_not_reachable"] = (
                f"{n_cols} columns committed; kMaxManifestEntries={K_MAX_MANIFEST_ENTRIES} needs a lowering hook")

        # --- Indirect fail-closed PROPERTY: whatever happened, the pool must be clean ----
        # If the write was rejected, no live ref may name a rejected manifest (fsck dangling==0) and
        # forced GC must reclaim any staged debris. If the write committed (no cap reached), the table
        # is consistent. Either way the standard_end fixpoint + assertions prove it.
        if not triggered:
            # The write committed; assert the data is queryable + replicas agree (an oracle).
            _common.assert_replicas_agree(result, cl, sql.table_checksum_query(table))

        end = _common.standard_end(ctx, result, [table, "s07_inlinecap"], expect_exception=True)
        # Explicit restatement of the fail-closed property as its own verdict.
        fsck = (end or {}).get("fsck_final", {})
        dangling = fsck.get("dangling")
        result.add(Verdict.check(
            "no live ref on rejected manifest", "fsck dangling==0 after attempt",
            dangling, dangling == 0,
            "" if dangling == 0 else "a dangling ref survived the attempted oversize op"))


@register
class S08(Scenario):
    name = "S08"
    title = "thousands of parts created quickly"
    priority = "P0"
    param_table = {
        # dev: a few thousand tiny parts is enough to exercise root-shard CAS contention without a
        # multi-minute run. ci/full push toward the spec's 50k-200k (or a time budget).
        "dev": {"n_parts": 2000, "rows_per_part": 1, "clients": 2},
        "ci": {"n_parts": 20000, "rows_per_part": 1, "clients": 4},
        "full": {"n_parts": 100000, "rows_per_part": 1, "clients": 8},
    }

    def run(self, ctx, result):
        cl = ctx.cluster
        p = ctx.params
        n_parts = int(p["n_parts"])
        rows_per_part = int(p["rows_per_part"])
        clients = max(1, int(p["clients"]))
        table = "s08_manyparts"
        result.observations["target_parts"] = n_parts
        ctx.log(f"S08: create ~{n_parts} tiny parts (merges stopped), {clients} client(s)")

        # Stop merges during creation; raise the part-count guards so MergeTree does not throw
        # TOO_MANY_PARTS before we reach the target (we WANT many active parts).
        extra = {
            "parts_to_throw_insert": "1000000",
            "parts_to_delay_insert": "1000000",
            "max_insert_block_size": "1",
        }
        for n in cl.nodes():
            sql.create_ca_table(n, table, columns="id UInt64, v UInt32", order_by="id",
                                extra_settings=extra, wide=True)
        for n in cl.nodes():
            try:
                n.command(f"SYSTEM STOP MERGES {table}")
            except Exception as e:
                ctx.log(f"S08: STOP MERGES on {n.container} raised: {e}")

        # --- Creation phase: many small INSERTs (each INSERT = one part) ------------------
        # Distribute inserts across replicas (round-robin) so root-shard CAS sees concurrent writers.
        nodes = cl.nodes()
        counters = _common.counters_window(ctx)
        latencies = []
        t0 = time.monotonic()
        failed_inserts = 0
        def insert_one(i):
            node = nodes[i % len(nodes)] if clients > 1 else nodes[0]
            base = i * 1000000
            gen = f"SELECT {base} + number AS id, toUInt32(number) AS v FROM numbers({rows_per_part})"
            ti = time.monotonic()
            # Distinct content per insert (base offset) so each is a genuine new part, not a dedup.
            node.command(f"INSERT INTO {table} {gen}", timeout=120)
            return time.monotonic() - ti

        # `clients` concurrent connections: a sequential loop needs five hours for 100000 parts.
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=clients) as pool:
            futures = [pool.submit(insert_one, i) for i in range(n_parts)]
            for i, f in enumerate(futures):
                try:
                    latencies.append(f.result())
                except Exception as e:
                    failed_inserts += 1
                    if failed_inserts <= 5:
                        ctx.log(f"S08: insert {i} raised: {str(e)[:160]}")
                if (i + 1) % 10000 == 0:
                    ctx.log(f"S08: {i + 1}/{n_parts} inserts")
        create_s = time.monotonic() - t0
        result.timings["s08_create_s"] = round(create_s, 1)
        result.observations["s08_failed_inserts"] = failed_inserts

        if latencies:
            latencies.sort()
            n = len(latencies)
            result.observations["s08_insert_latency_s"] = {
                "count": n,
                "p50": round(latencies[n // 2], 4),
                "p95": round(latencies[min(n - 1, int(n * 0.95))], 4),
                "max": round(latencies[-1], 4),
            }

        delta = counters().get("_total", {})
        result.observations["s08_create_counters"] = delta
        # Conditional writes are the family's `put` and `compare_and_swap` calls over every object. A
        # conflict is a lost race: a replace that found another version, or a create of a non-blob key
        # that found the key present (on a blob key `exists` is dedup, not contention).
        cas_total = observe.request_count(delta, None, "put") + observe.request_count(delta, None, "compare_and_swap")
        cas_conflict = observe.request_count(delta, None, "compare_and_swap", "conflict") + sum(
            observe.request_count(delta, o, "put", "exists")
            for o in ("manifest", "ref", "intent", "server_root", "gc_state", "other"))
        result.observations["s08_CasRootCas"] = cas_total
        result.observations["s08_CasRootCasConflict"] = cas_conflict
        result.observations["s08_CasRootGet"] = observe.request_count(delta, "ref", "get")

        # Inserts must fail only for expected MergeTree part-count pressure, never CA-metadata errors.
        result.add(Verdict.check(
            "no CA-metadata insert failures", "failures only from MergeTree part-count pressure",
            f"{failed_inserts} failed insert(s)", failed_inserts == 0,
            "" if failed_inserts == 0 else "some inserts failed — classify each (part-count guard vs "
                                           "CA metadata exception); see log"))

        # Parts summary while merges are stopped (creation peak).
        ps_node = nodes[0]
        try:
            ps_node.command(f"SYSTEM SYNC REPLICA {table}", timeout=600)
        except Exception as e:
            ctx.log(f"S08: SYNC before parts snapshot raised: {e}")
        ps = sql.parts_summary(ps_node, table)
        result.observations["s08_parts_at_peak"] = ps
        result.add(Verdict.check(
            "many active parts created", f"~{n_parts} active before merge",
            ps.get("active"), ps.get("active", 0) > 0))

        # Ref-object pool shape at peak — must not exceed the manifest hard caps. `root_shards`
        # placement (a small, config-bounded root-manifest shard fan-out) is gone; a table's ref
        # objects now live under `cas/ns/stream/<life-id>/` (pool_shape "refs" bucket), growing with the number
        # of ref-publish operations rather than a fixed shard count — see the module-level comment on
        # `REF_OBJECTS_SANITY_MULTIPLIER`.
        peak_shape = _manifests_shape()
        result.observations["s08_pool_at_peak"] = peak_shape
        if peak_shape.get("_ok") and peak_shape.get("refs"):
            ref_objs = peak_shape["refs"]["objects"]
            ref_bytes = peak_shape["refs"]["bytes"]
            # No tight a-priori bound exists any more (see module-level comment), so this is a
            # generous per-insert sanity ceiling that still catches a runaway/leak. Mean per-object
            # body is a proxy for one ref-log/snapshot object size (exact largest needs an fsck detail
            # row); comparing it against the manifest hard cap is a deliberately loose sanity bound —
            # ref-log/snapshot objects are not manifests, but should be nowhere near that cap.
            mean_ref_bytes = (ref_bytes // ref_objs) if ref_objs else 0
            result.observations["s08_ref_mean_bytes"] = mean_ref_bytes
            result.observations["s08_ref_objects"] = ref_objs
            sanity_bound = n_parts * REF_OBJECTS_SANITY_MULTIPLIER + 16
            result.add(Verdict.check(
                "ref objects proportional to insert volume (sanity bound; no root_shards fan-out any more)",
                f"<= {sanity_bound} ref objects (~{REF_OBJECTS_SANITY_MULTIPLIER}x n_parts={n_parts}, generous headroom)",
                ref_objs, ref_objs <= sanity_bound,
                "" if ref_objs <= sanity_bound else f"far more ref objects ({ref_objs}) than the sanity "
                                                    f"bound ({sanity_bound}) for {n_parts} inserts — "
                                                    "possible ref-object leak under cas/ns/stream/<life-id>/"))
            result.add(Verdict.check(
                "ref-object body under manifest hard cap (generous sanity bound)",
                f"mean ref-object body < {K_MAX_MANIFEST_ENCODED_BYTES/MIB:.0f} MiB",
                f"{mean_ref_bytes/MIB:.3f} MiB",
                mean_ref_bytes < K_MAX_MANIFEST_ENCODED_BYTES))
        else:
            result.add(Verdict.inconclusive(
                "ref objects proportional to insert volume",
                f"<= ~{REF_OBJECTS_SANITY_MULTIPLIER}x n_parts",
                "pool shape unavailable at peak (probe failed/timed out)"))

        # CAS contention on the per-table ref log: conflicts should be a small fraction of total CAS
        # ops. There is no root_shards fan-out any more (refs are per-table, not shard-distributed);
        # the ref-log-append batching/flat-combining lane (CASRefBatchFlushes/CASRefBatchedMutations)
        # is what keeps the actual underlying CAS attempt rate — and so the conflict rate — bounded
        # even under many concurrent writers to the same table.
        if cas_total > 0:
            ratio = cas_conflict / cas_total
            result.observations["s08_cas_conflict_ratio"] = round(ratio, 4)
            result.add(Verdict.check(
                "CAS contention bounded", "conflict ratio bounded (< 0.5)",
                f"{cas_conflict}/{cas_total} = {ratio:.3f}", ratio < 0.5,
                "" if ratio < 0.5 else "ref-log CAS conflict ratio high — contention not bounded by "
                                       "the batching lane as expected"))
        else:
            result.add(Verdict.inconclusive(
                "CAS contention bounded", "conflict ratio bounded",
                "no cas_requests_total put or compare_and_swap call observed in the creation window"))

        # --- Convergence phase: re-enable merges and force convergence -------------------
        ctx.log("S08: re-enabling merges and forcing convergence")
        for n in cl.nodes():
            try:
                n.command(f"SYSTEM START MERGES {table}")
            except Exception as e:
                ctx.log(f"S08: START MERGES on {n.container} raised: {e}")

        # Correctness oracle before/after convergence (data must be intact through the merge).
        _common.assert_replicas_agree(result, cl, sql.table_checksum_query(table))

        # standard_end OPTIMIZEs FINAL + drives forced GC to fixpoint; after that physical bytes should
        # converge toward referenced bytes.
        end = _common.standard_end(ctx, result, [table])

        ps_after = sql.parts_summary(nodes[0], table)
        result.observations["s08_parts_after_merge"] = ps_after
        result.add(Verdict.check(
            "parts converged after merge", "active parts << peak after OPTIMIZE FINAL",
            f"{ps_after.get('active')} active (peak {ps.get('active')})",
            ps_after.get("active", 0) <= max(1, ps.get("active", 0))))

        # Physical vs referenced bytes convergence (from the final fsck summary collected by end).
        fsck = (end or {}).get("fsck_final", {})
        phys = fsck.get("physical_bytes")
        ref = fsck.get("referenced_logical_bytes")
        result.observations["s08_physical_bytes"] = phys
        result.observations["s08_referenced_bytes"] = ref
        if phys is not None and ref is not None and ref > 0:
            # After GC, physical should be within a small multiple of referenced (no large orphan tail).
            ok = phys <= ref * 2 + (16 * MIB)
            result.add(Verdict.check(
                "physical bytes converge toward referenced",
                "physical <= ~2x referenced after merge+GC",
                f"physical={phys} referenced={ref}", ok,
                "" if ok else "physical bytes far exceed referenced after GC — orphan tail not reclaimed"))
        else:
            result.add(Verdict.inconclusive(
                "physical bytes converge toward referenced", "physical ~ referenced",
                "fsck physical/referenced byte fields unavailable"))
