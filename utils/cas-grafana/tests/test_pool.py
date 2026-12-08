import json
import os
import re
import unittest

from casgrafana import checks, drilldown, panels as P
from casgrafana.pool import pool_rows

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
WANTED = {
    "CASNamespacesLive", "CASNamespacesCreating", "CASNamespacesRemoving", "CASNamespacesStuckRemoving", "CASNamespacesHeld",
    "CASServerRootsLive", "CASServerRootsFenced", "CASRefLogObjects", "CASBlobsCondemned", "CASBlobsCondemnedStoredBytes",
    "CASBlobsCondemnedOldestAgeRounds", "CASBlobsReferenced", "CASBlobReferences", "CASPoolStatisticsAgeSeconds",
    "CASGCLastSuccessfulRoundDurationSeconds",
}
# Every `fsck` metric the server publishes.
WANTED_FSCK = {
    "CASFsckStatus", "CASFsckIsPartial", "CASFsckBlobsMissing", "CASFsckManifestsMissingOrMismatched",
    "CASFsckNamespacesChainBroken", "CASFsckGCRunsCorrupted", "CASFsckBlobsUnaccounted", "CASFsckBlobsUnreferenced",
    "CASFsckBlobsListedStoredBytes", "CASFsckAgeSeconds",
}


def queries():
    return [(p["title"], t["query"]) for row in pool_rows() for p in row["panels"] for t in p["targets"]]


class PoolRows(unittest.TestCase):
    def test_row_titles_and_collapsed(self):
        rows = pool_rows()
        self.assertEqual([r["title"] for r in rows], ["Pool: statistics", "Pool: fsck"])
        self.assertTrue(all(r["collapsed"] for r in rows))

    def test_every_wanted_metric_is_read(self):
        used = set(re.findall(r"'(CAS[A-Za-z]+)_'", " ".join(sql for _, sql in queries())))
        self.assertEqual((WANTED | WANTED_FSCK) - used, set())

    def test_metric_names_exist_in_the_source_tree(self):
        _, prefixes = checks.load_known_names(checks.source_root(ROOT))
        for name in WANTED | WANTED_FSCK:
            self.assertIn(name + "_", prefixes)
        self.assertEqual({p for p in prefixes if p.startswith("CASFsck")}, {n + "_" for n in WANTED_FSCK})

    def test_fsck_timeline_reads_the_status_and_colours_failed_red(self):
        panel = next(p for row in pool_rows() for p in row["panels"] if p["title"].startswith("fsck: status"))
        self.assertIn("'CASFsckStatus_'", panel["targets"][0]["query"])
        self.assertNotIn("CASFsckIsClean", json.dumps(pool_rows()))
        mapping = panel["fieldConfig"]["defaults"]["mappings"][0]["options"]
        self.assertEqual(mapping["1"]["text"], "Ok")
        self.assertEqual(mapping["5"]["text"], "Failed")
        self.assertEqual(mapping["5"]["color"], "red")
        self.assertEqual(sorted(mapping), ["1", "5"])

    def test_round_duration_names_both_statuses_that_set_it(self):
        panel = next(p for row in pool_rows() for p in row["panels"] if p["title"].startswith("Last successful GC round duration"))
        self.assertIn("`Ok` or `TooFewChanges`", panel["description"])

    def test_absent_series_stay_absent(self):
        for title, sql in queries():
            self.assertNotIn("ifNull", sql, title)
            self.assertNotIn("coalesce", sql, title)
            self.assertNotIn("fillZero", sql.lower(), title)

    def test_metric_prefix_does_not_match_a_longer_name(self):
        for title, sql in queries():
            self.assertNotIn("LIKE", sql, title)
        sql = dict(queries())["Deletion backlog: blobs"]
        self.assertIn("startsWith(metric, 'CASBlobsCondemned_')", sql)

    def test_dedup_ratio_is_null_without_blobs(self):
        sql = dict(queries())["Deduplication by count: references per referenced blob"]
        self.assertIn("if(blobs = 0, NULL, refs / blobs)", sql)

    def test_row_is_in_the_drilldown_after_gc(self):
        titles = [r["title"] for r in drilldown.build()["panels"] if r["type"] == "row"]
        self.assertEqual(titles.index("Pool: statistics"), titles.index("GC: anomalies") + 1)
        self.assertEqual(titles.index("Pool: fsck"), titles.index("Pool: statistics") + 1)

    def test_built_json_has_the_row(self):
        path = os.path.join(ROOT, "utils", "cas-grafana", "dashboards", "cas-drilldown.json")
        with open(path) as f:
            titles = [p["title"] for p in json.load(f)["panels"] if p["type"] == "row"]
        self.assertIn("Pool: statistics", titles)


class NameCheck(unittest.TestCase):
    def test_unknown_pool_metric_is_reported(self):
        out = []
        known, prefixes = checks.load_known_names(checks.source_root(ROOT))
        checks._check_query("x", "SELECT 1 FROM clusterAllReplicas('$cluster', system.asynchronous_metric_log) WHERE startsWith(metric, 'CASNamespacesNope_') AND $timeFilter " + P.SETTINGS, known, prefixes, out)
        self.assertTrue(any("CASNamespacesNope_" in p for p in out), out)
