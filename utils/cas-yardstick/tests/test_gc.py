import contextlib
import io
import json
import re
import time
import os
import shutil
import tempfile
import unittest

from yardstick import compare as cmp
from yardstick import gc
from yardstick import report as R

T0, T1 = 1_000_000, 2_000_000


class FakeClient:
    def __init__(self, rows):
        self.rows = rows
        self.queries = []

    def query(self, sql, settings=None, timeout=3600):
        if 'system.columns' in sql:
            return '1'  # the server has the `status` column: not a legacy log
        self.queries.append(sql)
        if 'cas_gc_log' in sql and 'Manual' in sql:
            return json.dumps(dict(status='Ok', blobs_condemned=0, blob_deletes_answered=0,
                                   manifests_deleted=0, blobs_deleted=0))
        return '\n'.join(json.dumps(r) for r in self.rows) if sql.startswith('SELECT') else ''


def row(round_attempt_id, t0, t1, finished):
    return dict(round_attempt_id=round_attempt_id, t0=t0, t1=t1, status='Ok', blobs_deleted=5, manifests_deleted=2,
                duration_microseconds=30000, finished=finished)


class EmulatingClient(FakeClient):
    """Applies the HAVING clause of `gc._SQL` to its rows, so tests exercise the filter the server would run."""
    def query(self, sql, settings=None, timeout=3600):
        if not sql.startswith('SELECT') or 'Manual' in sql or 'system.columns' in sql:
            return super().query(sql)
        self.queries.append(sql)
        m = re.search(r'HAVING \(\(finished = 0 AND t0 >= (\d+)\) OR t1 >= (\d+)\) AND t0 <= (\d+) ', sql)
        assert m, sql
        process_start, start, end = (int(x) for x in m.groups())
        kept = [r for r in self.rows
                if ((r['finished'] == 0 and r['t0'] >= process_start) or r['t1'] >= start) and r['t0'] <= end]
        return '\n'.join(json.dumps(r) for r in kept)


class CollectTest(unittest.TestCase):
    def test_flags_and_flush_first(self):
        c = FakeClient([row('a', T0 + 10, T1 - 10, 1), row('b', T0 - 10, T1 - 10, 1), row('c', T0 + 10, T1 + 10, 0)])
        rounds = gc.collect(c, T0, T1, 0)
        self.assertEqual(c.queries[0], 'SYSTEM FLUSH LOGS')
        self.assertIn(f't1 >= {T0}) AND t0 <= {T1}', c.queries[1])
        self.assertEqual([(r['round_attempt_id'], r['started_in_window'], r['finished_in_window']) for r in rounds],
                         [('a', True, True), ('b', False, True), ('c', True, False)])

    def test_bounds_are_compared_as_integers(self):
        c = FakeClient([])
        gc.collect(c, T0, T1, 0)
        self.assertIn('toUnixTimestamp64Micro(min(event_time_microseconds)) AS t0', c.queries[1])
        self.assertIn('toUnixTimestamp64Micro(max(event_time_microseconds)) AS t1', c.queries[1])

    def test_no_rows(self):
        self.assertEqual(gc.collect(FakeClient([]), T0, T1, 0), [])

    def test_unfinished_round_is_open_until_it_finishes(self):
        rounds = gc.collect(EmulatingClient([row('a', T0 - 20, T0 - 10, 0)]), T0, T1, T0 - 100)
        self.assertEqual([(r['started_in_window'], r['finished_in_window']) for r in rounds], [(False, False)])

    def test_unfinished_round_of_an_earlier_process_is_not_open(self):
        rounds = gc.collect(EmulatingClient([row('a', T0 - 20, T0 - 10, 0)]), T0, T1, T0 - 5)
        self.assertEqual(rounds, [])

    def test_finished_after_window_end_is_not_finished_in_window(self):
        rounds = gc.collect(FakeClient([row('a', T0 + 1, T1 + 1, 1)]), T0, T1, 0)
        self.assertFalse(rounds[0]['finished_in_window'])


class CompareTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir)

    def make_run(self, name, **manifest):
        d = os.path.join(self.dir, name)
        os.makedirs(d)
        fields = {f: 'x' for f in R.COMPAT_FIELDS}
        fields.update(manifest)
        R.write_manifest(os.path.join(d, 'manifest.tsv'), fields)
        rows = [dict(policy='cas', card='cycle', phase='cold', repeat=1, metric='wall', value=2.0, unit_count=1)]
        R.write_summary(os.path.join(d, 'summary.tsv'), R.build_summary(rows))
        return d

    def compare(self, a, b):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = cmp.compare_runs(a, b)
        return code, out.getvalue()

    def test_incompatible_prints_only_the_field(self):
        a, b = self.make_run('a', scale='1.0'), self.make_run('b', scale='0.1')
        code, out = self.compare(a, b)
        self.assertEqual(out, 'incompatible: scale\n')
        self.assertEqual(code, 1)

    def test_equal_manifests_render_the_comparison(self):
        a, b = self.make_run('a'), self.make_run('b')
        code, out = self.compare(a, b)
        self.assertEqual(code, 0)
        self.assertIn('cas cycle cold wall: cur 2.0', out)


class RunnerGcTest(unittest.TestCase):
    def run_card(self, policy, gc_rows):
        from tests.test_runner import FakeCard, FakeServer
        from yardstick import runner
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        c = FakeClient(gc_rows)
        deps = runner.Deps(run_id='R', runs_dir=d, endpoint='e', gc=True, scale=1.0, server=FakeServer([]),
                           client_for=lambda run_dir: _Client(c),
                           write_config=lambda *a: 'h', config_hashes={policy: 'h'})
        rows = runner.run_one(policy, FakeCard('c', has_hot=False), 1, deps)
        return d, c, rows

    def test_cas_window_writes_rounds_and_counts(self):
        d, c, rows = self.run_card('cas', [row('a', 0, 2 ** 62, 1)])
        by = {r['metric']: r['value'] for r in rows}
        self.assertEqual((by['gc_rounds'], by['gc_rounds_overlapping']), (0, 1))
        with open(os.path.join(d, 'R', 'cas', 'c', 'k1', 'cold', 'gc_rounds.tsv')) as f:
            lines = f.read().splitlines()
        self.assertEqual(lines[1].split('\t')[0], 'a')

    def test_plain_s3_never_queries_the_gc_log(self):
        d, c, rows = self.run_card('s3', [row('a', 0, 1, 1)])
        self.assertFalse([q for q in c.queries if 'cas_gc_log' in q])
        self.assertNotIn('gc_rounds', {r['metric'] for r in rows})

    def test_table_cell_shows_overlapping(self):
        rows = [dict(policy='cas', card='c', phase='cold', repeat=1, metric=m, value=v, unit_count=1)
                for m, v in (('gc_rounds', 2), ('gc_rounds_overlapping', 1))]
        table = R.render_table(R.build_summary(rows), ['cas'], [])
        self.assertIn('2, 1 overlapping', table)

    def test_table_cell_shows_the_range_over_repeats(self):
        rows = [dict(policy='cas', card='c', phase='hot', repeat=k, metric=m, value=v, unit_count=1)
                for k, inside, over in ((1, 0, 0), (2, 3, 0), (3, 0, 1))
                for m, v in (('gc_rounds', inside), ('gc_rounds_overlapping', over))]
        table = R.render_table(R.build_summary(rows), ['cas'], [])
        self.assertIn('0 (0..3), 0 (0..1) overlapping', table)


def finish(outcome, **work):
    counters = dict(blobs_condemned=0, blob_deletes_answered=0, manifests_deleted=0, blobs_deleted=0)
    return dict(status=outcome, **(counters | work))


class ScriptedClient:
    """Answers each Manual-RoundFinish query with the next scripted row; records every statement."""
    def __init__(self, finishes):
        self.finishes = list(finishes)
        self.queries = []

    def query(self, sql, settings=None, timeout=3600):
        if 'system.columns' in sql:
            return '1'  # the server has the `status` column: not a legacy log
        self.queries.append(sql)
        return json.dumps(self.finishes.pop(0)) if 'trigger = \'Manual\'' in sql else ''

    def runs(self):
        return self.queries.count('SYSTEM CAS GC RUN cas')


class DrainTest(unittest.TestCase):
    def test_stops_at_the_first_deferred(self):
        c = ScriptedClient([finish('Ok', blobs_deleted=3), finish('Deferred')])
        self.assertEqual(gc.drain(c), 2)
        self.assertEqual(c.runs(), 2)

    def test_stops_at_not_a_leader(self):
        self.assertEqual(gc.drain(ScriptedClient([finish('Skipped')])), 1)

    def test_stops_after_two_idle_successes(self):
        c = ScriptedClient([finish('Ok', manifests_deleted=1), finish('Ok'), finish('Ok')])
        self.assertEqual(gc.drain(c), 3)

    def test_work_between_idle_rounds_resets_the_count(self):
        c = ScriptedClient([finish('Ok'), finish('Ok', blobs_condemned=1), finish('Ok'),
                            finish('Ok')])
        self.assertEqual(gc.drain(c), 4)

    def test_each_work_counter_counts_as_work(self):
        for counter in ('blobs_condemned', 'blob_deletes_answered', 'manifests_deleted', 'blobs_deleted'):
            c = ScriptedClient([finish('Ok', **{counter: 1}), finish('Ok'), finish('Ok')])
            self.assertEqual(gc.drain(c), 3, counter)

    def test_caps_at_eight_rounds(self):
        c = ScriptedClient([finish('Ok', blobs_deleted=1)] * 20)
        self.assertEqual(gc.drain(c), 8)
        self.assertEqual(c.runs(), 8)

    def test_flushes_logs_before_reading_each_round(self):
        c = ScriptedClient([finish('Deferred')])
        gc.drain(c)
        self.assertEqual(c.queries[:2], ['SYSTEM CAS GC RUN cas', 'SYSTEM FLUSH LOGS'])

    def test_missing_finish_row_raises(self):
        class Silent(ScriptedClient):
            def query(self, sql, settings=None, timeout=3600):
                self.queries.append(sql)
                return ''
        with self.assertRaises(RuntimeError):
            gc.drain(Silent([]))


class WindowGcTest(unittest.TestCase):
    def run_card(self, policy, gc_on=True, **card_args):
        from tests.test_runner import FakeCard, FakeClient, FakeServer
        from yardstick import runner
        log = []
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)

        class Logging(FakeClient):
            def events(self):
                log.append('events')
                return super().events()

            def query(self, sql, settings=None, timeout=3600):
                log.append(sql)
                return super().query(sql)

        deps = runner.Deps(run_id='R', runs_dir=d, endpoint='e', gc=gc_on, scale=1.0, server=FakeServer([]),
                           client_for=lambda run_dir: Logging(), write_config=lambda *a: 'h',
                           config_hashes={policy: 'h'})
        card = FakeCard('c', has_hot=False, **card_args)
        return d, log, runner.run_one(policy, card, 1, deps)

    def test_stop_precedes_the_first_snapshot_and_start_follows_the_drain(self):
        _, log, _ = self.run_card('cas')
        interesting = [e for e in log if e in ('events', 'SYSTEM CAS GC STOP cas', 'SYSTEM CAS GC START cas',
                                               'SYSTEM CAS GC RUN cas')]
        self.assertEqual(interesting, ['SYSTEM CAS GC STOP cas', 'events', 'events', 'events', 'SYSTEM CAS GC RUN cas',
                                       'SYSTEM CAS GC RUN cas', 'events', 'SYSTEM CAS GC START cas'])

    def test_gc_rows_carry_the_unit_count(self):
        d, _, rows = self.run_card('cas')
        by = {r['metric']: r for r in rows}
        for m in ('gc_wall', 'gc_drain_rounds', 'gc_GET', 'gc_PUT', 'gc_HEAD', 'gc_LIST', 'gc_DELETE', 'gc_COPY',
                  'gc_ABORT', 'gc_bytes_read', 'gc_bytes_written'):
            self.assertEqual(by[m]['unit_count'], 4, m)
        self.assertEqual(by['gc_drain_rounds']['value'], 2)
        self.assertEqual(by['gc_GET']['value'], 7)
        self.assertTrue(os.path.isfile(os.path.join(d, 'R', 'cas', 'c', 'k1', 'cold', 'events_gc_delta.tsv')))

    def test_foreground_delta_excludes_the_drain(self):
        _, _, rows = self.run_card('cas')
        self.assertEqual({r['metric']: r['value'] for r in rows}['GET'], 7)

    def test_start_is_issued_when_the_measured_step_raises(self):
        d, log, rows = self.run_card('cas', fail_in='cold')
        self.assertEqual([r['value'] for r in rows], ['FAILED'])
        self.assertEqual(log.count('SYSTEM CAS GC STOP cas'), 1)
        self.assertEqual(log.count('SYSTEM CAS GC START cas'), 1)
        self.assertNotIn('SYSTEM CAS GC RUN cas', log)

    def test_gc_off_runs_no_gc_statement_and_has_no_gc_request_rows(self):
        _, log, rows = self.run_card('cas', gc_on=False)
        self.assertFalse([q for q in log if q.startswith('SYSTEM CAS GC')])
        self.assertEqual([r['metric'] for r in rows if r['metric'].startswith('gc_')],
                         ['gc_rounds', 'gc_rounds_overlapping'])

    def test_plain_s3_runs_no_gc_statement_and_has_no_gc_rows(self):
        _, log, rows = self.run_card('s3')
        self.assertFalse([q for q in log if 'GC' in q])
        self.assertEqual([r['metric'] for r in rows if r['metric'].startswith('gc_')], [])


class GcReportTest(unittest.TestCase):
    def rows(self, repeats=((1, 2.0, 10),)):
        out = []
        for k, wall, get in repeats:
            for m, v in (('wall', 1.0), ('GET', 1), ('gc_wall', wall), ('gc_GET', get), ('gc_PUT', 2), ('gc_HEAD', 0),
                         ('gc_LIST', 4), ('gc_DELETE', 6), ('gc_drain_rounds', 2)):
                out.append(dict(policy='cas', card='c', phase='cold', repeat=k, metric=m, value=v, unit_count=2))
        return out

    def test_gc_line_follows_the_per_unit_line(self):
        lines = R.render_table(R.build_summary(self.rows()), ['cas'], [], {'c': 'insert'}).splitlines()
        i = next(i for i, line in enumerate(lines) if line.startswith('per insert c/cold cas:'))
        self.assertEqual(lines[i + 1], 'gc per insert c/cold cas: wall=1 GET=5 PUT=1 HEAD=0 LIST=2 DELETE=3')

    def test_no_gc_line_without_gc_rows(self):
        rows = [r for r in self.rows() if not r['metric'].startswith('gc_')]
        self.assertNotIn('gc per', R.render_table(R.build_summary(rows), ['cas'], [], {'c': 'insert'}))

    def test_gc_marks_follow_the_foreground_rules(self):
        summary = R.build_summary(self.rows(((1, 1.0, 10), (2, 2.0, 12))))
        marks = {r['metric']: r['mark'] for r in summary}
        self.assertEqual((marks['gc_GET'], marks['gc_wall'], marks['gc_PUT']), ('~', 'noisy', ''))

    def test_header_mentions_the_pause_only_with_gc_on(self):
        on = R.render_header({'scale': '1', 'repeats': '1', 'gc': 'on'}, [])
        off = R.render_header({'scale': '1', 'repeats': '1', 'gc': 'off'}, [])
        self.assertIn('GC paused in the window: cas columns are the foreground only; '
                      '"gc per ..." lines are the manual rounds run after it\n', on)
        self.assertNotIn('GC paused', off)


class TwoProcessesTest(unittest.TestCase):
    def test_round_cut_by_the_cold_reset_stop_counts_in_no_window(self):
        from tests.test_runner import FakeCard, FakeServer
        from yardstick import runner

        class TimedServer(FakeServer):
            def start(self, run_dir):
                super().start(run_dir)
                self.started_us = getattr(self, 'started_us', []) + [time.time_ns() // 1000]

        server = TimedServer([])

        class Rounds(EmulatingClient):
            # One unfinished round per process lifetime, each starting 1 us after its process.
            @property
            def rows(self):
                return [row(f'p{i}', t + 1, t + 2, 0) for i, t in enumerate(server.started_us)]

            @rows.setter
            def rows(self, value):
                pass

        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        c = Rounds([])
        deps = runner.Deps(run_id='R', runs_dir=d, endpoint='e', gc=True, scale=1.0, server=server,
                           client_for=lambda run_dir: _Client(c), write_config=lambda *a: 'h',
                           config_hashes={'cas': 'h'})
        rows = runner.run_one('cas', FakeCard('c', cold_reset=True), 1, deps)
        self.assertEqual(len(server.started_us), 2)
        for phase in ('cold', 'hot'):
            with open(os.path.join(d, 'R', 'cas', 'c', 'k1', phase, 'gc_rounds.tsv')) as f:
                self.assertEqual([line.split('\t')[0] for line in f.read().splitlines()[1:]], ['p1'], phase)
        self.assertEqual({r['value'] for r in rows if r['metric'] == 'gc_rounds_overlapping'}, {1})


class FailingLogClient(FakeClient):
    def query(self, sql, settings=None, timeout=3600):
        if 'cas_gc_log' in sql:
            raise RuntimeError(sql, 'UNKNOWN_TABLE')
        return super().query(sql)


class GcFailureTest(unittest.TestCase):
    def test_failing_gc_log_query_fails_the_pass(self):
        from tests.test_runner import FakeCard, FakeServer
        from yardstick import runner
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        c = FailingLogClient([])
        deps = runner.Deps(run_id='R', runs_dir=d, endpoint='e', gc=True, scale=1.0, server=FakeServer([]),
                           client_for=lambda run_dir: _Client(c), write_config=lambda *a: 'h',
                           config_hashes={'cas': 'h'})
        rows = runner.run_one('cas', FakeCard('c', has_hot=False), 1, deps)
        self.assertEqual([(r['phase'], r['metric'], r['value']) for r in rows], [('cold', 'status', 'FAILED')])


class TableColumnsTest(unittest.TestCase):
    def test_gc_column_only_for_cas_policies(self):
        rows = [dict(policy=p, card='c', phase='cold', repeat=1, metric='wall', value=1.0, unit_count=1)
                for p in ('cas', 's3')]
        header = R.render_table(R.build_summary(rows), ['cas', 's3'], []).splitlines()[2]
        self.assertEqual(header.count('gc_rounds'), 1)


class CliTest(unittest.TestCase):
    def setUp(self):
        import importlib.util
        tool = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        spec = importlib.util.spec_from_file_location('yardstick_cli', os.path.join(tool, 'yardstick.py'))
        self.cli = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.cli)
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        os.makedirs(os.path.join(self.dir, 'reference'))
        self.cli.TOOL_DIR = self.dir
        self.run_dir = self.make_run('run')
        self.ran = []

        def stub_run(args):
            self.ran.append(args)
            args.run_root = self.run_dir
            return 0
        self.cli.run = stub_run

    def make_run(self, name, **manifest):
        d = os.path.join(self.dir, name)
        os.makedirs(d)
        R.write_manifest(os.path.join(d, 'manifest.tsv'), {f: 'x' for f in R.COMPAT_FIELDS} | manifest)
        rows = [dict(policy='cas', card='cycle', phase='cold', repeat=1, metric='wall', value=2.0, unit_count=1)]
        R.write_summary(os.path.join(d, 'summary.tsv'), R.build_summary(rows))
        return d

    def set_current(self, text):
        with open(os.path.join(self.dir, 'reference', 'CURRENT'), 'w') as f:
            f.write(text)

    def main(self, *argv):
        import unittest.mock
        out, err = io.StringIO(), io.StringIO()
        with unittest.mock.patch('sys.argv', ['yardstick.py', *argv]), contextlib.redirect_stdout(out), \
                contextlib.redirect_stderr(err):
            try:
                code = self.cli.main()
            except SystemExit as e:
                code = e.code
        return code, out.getvalue(), err.getvalue()

    def test_run_compare_uses_current(self):
        self.make_run('ref')
        self.set_current('../ref\n')
        code, out, _ = self.main('run', '--binary', 'b', '--compare')
        self.assertEqual(code, 0)
        self.assertIn('cas cycle cold wall: cur 2.0', out)

    def test_run_compare_with_empty_current_fails_after_the_run(self):
        self.set_current('')
        code, out, err = self.main('run', '--binary', 'b', '--compare')
        self.assertEqual(len(self.ran), 1)
        self.assertNotEqual(code, 0)
        self.assertIn('no reference', err)

    def test_run_compare_with_explicit_reference(self):
        code, out, _ = self.main('run', '--binary', 'b', '--compare', '--reference', self.make_run('ref2'))
        self.assertEqual(code, 0)
        self.assertIn('cas cycle cold wall', out)

    def test_compare_with_explicit_dir(self):
        code, out, _ = self.main('compare', self.run_dir, self.make_run('ref3', scale='2'))
        self.assertEqual((code, out), (1, 'incompatible: scale\n'))

    def test_compare_with_empty_current_exits_with_message(self):
        self.set_current('')
        code, _, _ = self.main('compare', self.run_dir)
        self.assertIn('no reference', str(code))

    def test_missing_reference_dir_exits_with_message(self):
        self.set_current('nowhere')
        code, _, _ = self.main('compare', self.run_dir)
        self.assertIn('no reference', str(code))


class _Client:
    def __init__(self, inner):
        self.inner = inner

    def query(self, sql, settings=None, timeout=3600):
        return self.inner.query(sql)

    def events(self):
        return {}

    def request_cells(self):
        return {}

    def settle(self, table, timeout=60):
        pass

    def drop_caches(self):
        pass


if __name__ == '__main__':
    unittest.main()
