import os
import unittest

from casgrafana import drilldown, checks

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))


def panel(rows, title):
    return next(p for r in rows for p in r["panels"] if p["title"] == title)


class GcRows(unittest.TestCase):
    def test_row_titles(self):
        self.assertEqual([r["title"] for r in drilldown.gc_rows()],
                         ["GC: rounds", "GC: stage flow", "GC: phases", "GC: round cost", "GC: ref-log cleanup", "GC: anomalies"])
        self.assertTrue(all(r["collapsed"] for r in drilldown.gc_rows()))

    def test_rounds_panel_groups_by_status(self):
        sql = panel(drilldown.gc_rows(), "Rounds per interval, by status and host")["targets"][0]["query"]
        self.assertIn("concat(hostName(), ' ', toString(status))", sql)

    def test_rounds_panel_colors_outcomes(self):
        p = panel(drilldown.gc_rows(), "Rounds per interval, by status and host")
        regexps = {o["matcher"]["options"] for o in p["fieldConfig"]["overrides"] if o["matcher"]["id"] == "byRegexp"}
        self.assertIn(".*TooFewChanges$", regexps)
        self.assertIn(".*NotLeader$", regexps)
        self.assertNotIn(".*Deferred$", regexps)

    def test_last_rounds_shows_no_error_name_for_code_zero(self):
        sql = panel(drilldown.gc_rows(), "Last 50 rounds")["targets"][0]["query"]
        self.assertIn("if(error_code = 0, '', errorCodeToName(error_code)) AS \"Error name\"", sql)

    def test_requests_per_deleted_object_names_the_delete_source(self):
        p = panel(drilldown.gc_rows(), "Requests issued per deleted object")
        self.assertIn("`DiskS3DeleteObjects`", p["description"])

    def test_leader_timeline_uses_async_metric(self):
        sql = panel(drilldown.gc_rows(), "GC leader (1 = this host leads)")["targets"][0]["query"]
        self.assertIn("metric LIKE 'CASGCIsLeader_%'", sql)
        self.assertIn("replaceOne(metric, 'CASGCIsLeader_', '') IN ($disk)", sql)

    def test_phase_table_reads_profile_events_map(self):
        sql = panel(drilldown.gc_rows(), "Phases: duration and requests per phase")["targets"][0]["query"]
        for k in ("ProfileEvents['DiskS3DeleteObjects']", "phase_metrics['candidate_head_takes']",
                  "phase_metrics['spare_head_reads_inline']", "quantile(0.99)(duration_microseconds)"):
            self.assertIn(k, sql)
        for k in ("_requests_issued", "delete_requests"):
            self.assertNotIn(k, sql)
        self.assertNotIn("ProfileEvents['S3ListObjects']", sql)

    def test_round_cost_uses_phase_metrics_counters(self):
        sql = panel(drilldown.gc_rows(), "Requests issued per round, by verb")["targets"][0]["query"]
        self.assertIn("phase_metrics['ref_log_reads_ahead']", sql)
        self.assertIn("phase_metrics['ref_log_reads_inline']", sql)
        self.assertIn("sumIf(ProfileEvents['DiskS3DeleteObjects'], event_type = 'PhaseFinish')", sql)
        self.assertIn("GROUP BY gc_round_attempt_id", sql)
        self.assertIn("event_type = 'PhaseFinish'", sql)
        self.assertNotIn("ProfileEvents['S3PutObject']", sql)

    def test_build_passes_checks_with_repo_names(self):
        known, async_prefixes = checks.load_known_names(checks.source_root(ROOT))
        probs = [p for p in checks.check_dashboards([drilldown.build()], known, async_prefixes) if "variables" not in p]
        unknown = [p for p in probs if "unknown" in p]
        if unknown and not os.environ.get("CAS_SOURCE_ROOT"):
            self.skipTest("the server source of this checkout lacks names the board reads; "
                          "set CAS_SOURCE_ROOT to the server checkout: " + "; ".join(unknown))
        self.assertEqual(probs, [])


class ObjectRows(unittest.TestCase):
    def test_rows_between_gc_and_writes(self):
        titles = [r["title"] for r in drilldown.build()["panels"] if r["type"] == "row"]
        objects = [t for t in titles if t.startswith("Objects:")]
        self.assertEqual(objects, ["Objects: blobs", "Objects: manifests", "Objects: refs", "Objects: namespaces", "Objects: GC state"])
        self.assertLess(titles.index("GC: anomalies"), titles.index("Objects: blobs"))
        self.assertLess(titles.index("Objects: GC state"), titles.index("Writes: mounts now"))

    def test_blobs_row(self):
        titles = [p["title"] for p in next(r for r in drilldown.object_rows() if r["title"] == "Objects: blobs")["panels"]]
        for t in ("Blobs per 5 minutes: written, reused, deleted", "Blob events per 5 minutes (cas_log)",
                  "Blob bytes per 5 minutes: published vs reused", "Bytes uploaded under blobs/ per 5 minutes", "Net blobs over the period"):
            self.assertIn(t, titles)
        sql = panel(drilldown.object_rows(), "Blob events per 5 minutes (cas_log)")["targets"][0]["query"]
        self.assertIn("event_type IN ('BlobWrite', 'BlobReuse'", sql)

    def test_refs_row_has_totals_and_snapshot_bytes(self):
        titles = [p["title"] for p in next(r for r in drilldown.object_rows() if r["title"] == "Objects: refs")["panels"]]
        for t in ("Ref-log keys per round (total)", "Snapshots and checkpoints per round (total)",
                  "Ref commits per 5 minutes: batches, mutations, snapshots", "Snapshot bytes per 5 minutes"):
            self.assertIn(t, titles)
        sql = panel(drilldown.object_rows(), "Snapshot bytes per 5 minutes")["targets"][0]["query"]
        self.assertIn("CASRefSnapshotPutBytes", sql)

    def test_namespaces_and_gc_state_rows(self):
        ns = [p["title"] for p in next(r for r in drilldown.object_rows() if r["title"] == "Objects: namespaces")["panels"]]
        self.assertIn("Namespaces per round: removed, changed", ns)
        gc = [p["title"] for p in next(r for r in drilldown.object_rows() if r["title"] == "Objects: GC state")["panels"]]
        self.assertIn("GC state: seal bytes per round", gc)
        self.assertIn("GC state bytes uploaded per 5 minutes, by sub-prefix", gc)

    def test_latest_round_inventory_reads_phase_metrics(self):
        sql = panel(drilldown.object_rows(), "Inventory, latest round")["targets"][0]["query"]
        for key in ("ref_log_keys_listed", "ref_keys_listed"):
            self.assertIn(f"mapContains(phase_metrics, '{key}')", sql)
        self.assertIn("/* now */", sql)

    def test_no_system_parts_anywhere(self):
        for p, _ in checks.iter_panels(drilldown.build()):
            for t in p["targets"]:
                self.assertNotIn("system.parts", t["query"], p["title"])

    def test_namespaces_per_round_reads_published_keys(self):
        sql = panel(drilldown.object_rows(), "Namespaces per round: removed, changed")["targets"][0]["query"]
        self.assertIn("namespace_removals_folded", sql)
        self.assertIn("namespaces_with_folded_logs", sql)
        self.assertIn("GROUP BY gc_round_attempt_id", sql)


class PublishedPhaseKeys(unittest.TestCase):
    """`cas_gc_log` writes only the keys of `gcPublishedPhaseKeys`; any other key reads as absent, i.e. zero or NULL."""

    def test_every_phase_key_the_boards_read_is_published(self):
        import json
        import re
        from casgrafana import overview
        header = os.path.join(checks.source_root(ROOT), checks.CAS_DISK_SOURCES, "Gc/CasGcPhaseNames.h")
        with open(header) as f:
            text = f.read()
        constants = dict(re.findall(r'const char \* ([a-z_0-9]+) = "([a-z_0-9]+)"', text))
        body = text[text.index("gcPublishedPhaseKeys(GcPhase phase)"):]
        body = body[:body.index("\n}\n")]
        published = {constants[name] for name in re.findall(r"\b[a-z_0-9]+\b", body) if name in constants}
        self.assertIn("ref_logs_applied", published)
        text = json.dumps([drilldown.build(), overview.build()])
        used = set(re.findall(r"phase_metrics(?:\[|, )'([a-z_0-9]+)'", text.replace("\\'", "'")))
        self.assertTrue(used)
        self.assertEqual(used - published, set())


class WritesRows(unittest.TestCase):
    def test_row_titles(self):
        self.assertEqual([r["title"] for r in drilldown.writes_rows()],
                         ["Writes: mounts now", "Writes: lease", "Writes: conditional writes", "Writes: ref lane",
                          "Writes: blobs and dedup", "Writes: caches", "Writes: replication"])

    def test_mounts_now_refreshes_slowly_and_has_no_time_filter(self):
        p = panel(drilldown.writes_rows(), "Mounts now")
        self.assertEqual(p["interval"], "5m")
        sql = p["targets"][0]["query"]
        self.assertIn("system.cas_pool_members", sql)
        self.assertIn("lease_renewal_number", sql)
        self.assertNotIn("$timeFilter", sql)
        self.assertIn("dateDiff('second', now(), lease_expiration_time)", sql)

    def test_disks_now_reads_the_disk_and_gc_tables_without_a_time_filter(self):
        p = panel(drilldown.writes_rows(), "Disks now")
        self.assertEqual(p["interval"], "5m")
        sql = p["targets"][0]["query"]
        self.assertNotIn("reason_code", sql)
        for needle in ("system.cas_disks", "system.cas_gc ", "state_detail", "namespaces_wedged", "is_leader"):
            self.assertIn(needle, sql)
        self.assertNotIn("$timeFilter", sql)

    def test_dedup_ratio(self):
        sql = panel(drilldown.writes_rows(), "Dedup ratio (%)")["targets"][0]["query"]
        self.assertIn("100 * sum(ProfileEvent_CASBlobsReused) / greatest(sum(ProfileEvent_CASBlobsReused) + sum(ProfileEvent_CASBlobsWritten), 1)", sql)

    def test_decode_cache_vs_cap(self):
        sql = panel(drilldown.writes_rows(), "Manifest decode cache bytes vs 128 MiB default cap")["targets"][0]["query"]
        self.assertIn("max(CurrentMetric_CASManifestDecodeCacheBytes)", sql)
        self.assertIn("134217728", sql)


class S3Rows(unittest.TestCase):
    def test_request_family_is_a_live_view(self):
        sql = panel(drilldown.s3_rows(), "CAS requests by object, request and outcome, since server start")["targets"][0]["query"]
        self.assertIn("system.dimensional_metrics", sql)
        self.assertIn("metric = 'cas_requests_total'", sql)
        self.assertIn("/* now */", sql)

    def test_row_titles(self):
        self.assertEqual([r["title"] for r in drilldown.s3_rows()],
                         ["S3: by verb", "S3: who makes requests", "S3: cost estimate", "S3: errors and throttling", "S3: cost per unit", "S3: latency"])

    def test_cost_uses_price_variables(self):
        sql = panel(drilldown.s3_rows(), "Estimated cost per day (USD)")["targets"][0]["query"]
        self.assertIn("$price_put_per_1000", sql)
        self.assertIn("$price_get_per_1000", sql)

    def test_write_errors_panel_carries_the_412_caveat(self):
        p = panel(drilldown.s3_rows(), "S3 write request errors per second (see description)")
        self.assertIn("412", p["description"])
        self.assertIn("409", p["description"])

    def test_counters_row_is_last_and_dynamic(self):
        d = drilldown.build()
        last = d["panels"][-1]
        self.assertEqual(last["title"], "All CAS counters, nonzero in range")
        sql = last["panels"][0]["targets"][0]["query"]
        self.assertIn("system.columns", sql)
        self.assertIn("name LIKE 'ProfileEvent_CAS%'", sql)

    def test_price_variables_declared_in_drilldown_only(self):
        d = drilldown.build()
        names = [v["name"] for v in d["templating"]["list"]]
        self.assertEqual(names[:4], ["datasource", "cluster", "host", "disk"])
        self.assertIn("price_put_per_1000", names)


if __name__ == "__main__":
    unittest.main()
