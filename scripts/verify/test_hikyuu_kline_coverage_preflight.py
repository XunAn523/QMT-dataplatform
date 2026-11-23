from contextlib import redirect_stdout
import datetime as dt
import gzip
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import hikyuu_kline_coverage_preflight as task


def identity(code='600001', market='SH', kind='EQUITY', **kwargs):
    return dict(market=market, code=code, kind=kind, name='test', type=1,
                valid=1, startDate=20240307, endDate=99999999, **kwargs)


def actual(days, code='600001'):
    return dict(code=code, first=days[0][0]+' 09:31:00', last=days[-1][0]+' 15:00:00', days=days)


def save(path, value):
    path.write_text(json.dumps(value), encoding='utf-8')


class CoverageTests(unittest.TestCase):
    def test_queries_are_read_only_and_scoped_with_timezone_and_bounded_results(self):
        for name, table in [('DAY', 'day_k'), ('1MIN', 'min_k'), ('WEEK', 'week_k')]:
            sql = task.coverage_query(dict(name=name, target_table=table), 'SZ', ['000001'], '2026-10-21')
            self.assertTrue(sql.startswith('SELECT '))
            self.assertIn("PREWHERE market='SZ' AND code IN ('000001')", sql)
            self.assertIn("toDateTime('2026-10-22 00:00:00','Asia/Shanghai')", sql)
            self.assertIn('GROUP BY code,trade_day) GROUP BY code', sql)
            self.assertNotIn('JOIN', sql)
            self.assertNotIn('INSERT', sql)
        with self.assertRaises(ValueError):
            task.coverage_query(dict(target_table='factor_day'), 'SZ', ['000001'], '2026-10-21')
        with self.assertRaises(ValueError):
            task.coverage_query(dict(target_table='day_k'), 'SZ', ["0'); DROP"], '2026-10-21')

    def test_only_proven_read_limit_splits_the_read_batch(self):
        def query(sql, **settings):
            self.assertEqual(settings, dict(max_rows_to_read=50000000))
            if "'000001','000002'" in sql:
                raise HTTPError('http://localhost', 500, 'limit', {},
                                io.BytesIO(b'Code: 158. TOO_MANY_ROWS'))
            return [dict(code='000001' if "'000001'" in sql else '000002')]
        db = Mock(rows=Mock(side_effect=query))
        result = task.query_batch(db, dict(target_table='min_k'), 'SZ', ['000001', '000002'], '2026-10-21')
        self.assertEqual([row['code'] for row in result], ['000001', '000002'])
        self.assertEqual(db.rows.call_count, 3)
        for body, status in [(b'Code: 60. UNKNOWN_TABLE', 500), (b'Unauthorized', 401)]:
            db.rows.reset_mock(side_effect=True)
            db.rows.side_effect = HTTPError('http://localhost', status, 'error', {}, io.BytesIO(body))
            with self.assertRaises(ValueError):
                task.query_batch(db, dict(target_table='min_k'), 'SZ', ['000001', '000002'], '2026-10-21')
            self.assertEqual(db.rows.call_count, 1)

    def test_missing_days_are_candidates_not_assertions_of_missing_trades(self):
        record = task.analyze(dict(name='1MIN'), identity(), actual([
            ['2026-10-19', 240, 240], ['2026-10-21', 241, 241]]),
            {'2026-10-16', '2026-10-19', '2026-10-20', '2026-10-21', '2026-10-22'})
        self.assertEqual(record['missing_dates_vs_own_day_within_observed_span']['dates'], ['2026-10-20'])
        self.assertEqual(record['day_reference_before_period_start']['dates'], ['2026-10-16'])
        self.assertEqual(record['day_reference_after_period_end']['dates'], ['2026-10-22'])
        self.assertEqual(record['count_review_dates']['count'], 0)
        self.assertTrue(record['continuity'].startswith('NOT_CERTIFIED'))

    def test_duplicates_and_nonstandard_counts_are_recorded_and_empty_stays_empty(self):
        record = task.analyze(dict(name='5MIN'), identity(), actual([['2026-10-21', 48, 47]]), set())
        self.assertEqual(record['duplicate_dates']['count'], 1)
        self.assertEqual(record['count_review_dates']['count'], 1)
        empty = task.analyze(dict(name='DAY'), identity(), None, set())
        self.assertIsNone(empty['first'])
        self.assertEqual(empty['status'], 'NO_DATA')

    def test_no_global_complete_range_inferred_from_unequal_security_boundaries(self):
        one = task.analyze(dict(name='DAY'), identity(), actual([['2024-03-07', 1, 1]]), set())
        two = task.analyze(dict(name='DAY'), identity(code='600002'), actual([['2026-10-21', 1, 1]]), set())
        summary = task.range_summary([one, two])['EQUITY']
        self.assertEqual(summary['first_range'], ['2024-03-07 09:31:00', '2026-10-21 09:31:00'])
        self.assertNotIn('complete', summary)

    def test_none_reply_is_error_not_a_depth_boundary_and_empty_must_repeat(self):
        for values in ([None], [[], None], [[], [dict(year=2026)]]):
            api = Mock(get_security_bars=Mock(side_effect=values))
            checked = task.CheckedTDX(api)
            with self.assertRaises(ConnectionError):
                checked.get_security_bars(8, 0, '000001', 800, 1)
        api = Mock(get_security_bars=Mock(side_effect=[[], []]))
        self.assertEqual(task.CheckedTDX(api).get_security_bars(8, 0, '000001', 800, 1), [])

    def test_scope_excludes_bonds_bshares_and_unaccepted_funds_includes_inactive_equities(self):
        stocks = [dict(identity(), valid=0), dict(identity(code='110001'), type=7),
                  dict(identity(code='900001'), type=3),
                  dict(identity(code='510001'), type=5), dict(identity(code='510002'), type=5),
                  dict(identity(code='000001'), type=2)]
        fund = dict(plan=dict(identities=[dict(market='SH', code='510001')]))
        db = Mock(rows=Mock(return_value=stocks))
        with patch.object(task, 'index_identities', return_value=[('SH', '000001')]):
            result = task.identity_scope(db, fund)
        self.assertEqual([row['code'] for row in result], ['000001', '510001', '600001'])
        self.assertEqual(result[-1]['valid'], 0)
        with patch.object(task, 'index_identities', return_value=[('SH', '000001')]):
            db.rows.return_value = stocks + [stocks[0]]
            with self.assertRaisesRegex(ValueError, 'Duplicate'):
                task.identity_scope(db, fund)

    def test_inventory_artifacts_are_full_but_mutating_snapshot_invalidates_result(self):
        periods = [dict(name='DAY', target_table='day_k', tdx_category=9),
                   dict(name='1MIN', target_table='min_k', tdx_category=8)]
        metadata = dict(through='2026-10-21', tables=[dict(name=str(i), uuid='u') for i in range(10)])
        scope = [dict(identity(code='000001', kind='INDEX'), type=2)]
        def rows(_db, period, *_args):
            return [actual([['2026-10-21', 1 if period['name']=='DAY' else 240,
                                         1 if period['name']=='DAY' else 240]], code='000001')]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory)
            for changed in (False, True):
                after = dict(metadata, through='2026-10-22') if changed else metadata
                with patch.object(task, 'load_fund_release', return_value={}), \
                        patch.object(task, 'snapshot', side_effect=[metadata, after]), \
                        patch.object(task, 'identity_scope', return_value=scope), \
                        patch.object(task, 'enabled_periods', return_value=periods), \
                        patch.object(task, 'query_batch', side_effect=rows), \
                        patch.object(task, 'source_probe', return_value=[]), \
                        patch.object(task, 'durable_json', side_effect=save), redirect_stdout(io.StringIO()):
                    if changed:
                        with self.assertRaisesRegex(ValueError, 'changed during inventory'):
                            task.run(Mock(), output)
                    else:
                        report = task.run(Mock(), output)
                        self.assertFalse(report['production_writes'])
                        self.assertTrue(report['source_depth_is_sample_only'])
                        with gzip.open(output / 'day-counts.jsonl.gz', 'rt', encoding='utf-8') as stream:
                            self.assertEqual(len(stream.readlines()), 2)

    def test_long_period_gap_uses_native_period_units_not_a_fixed_close_date(self):
        record = task.analyze(dict(name='MONTH'), identity(), actual([
            ['2026-07-31', 1, 1], ['2026-09-30', 1, 1]]),
            {'2026-07-31', '2026-08-03', '2026-09-01', '2026-09-30'})
        self.assertEqual(record['missing_long_units_vs_own_day'], dict(count=1, units=['2026-08']))
        self.assertEqual(task.period_unit('QUARTER', '2026-10-21'), '2026-Q4')
        self.assertEqual(task.period_unit('WEEK', '2026-10-21'), '2026-10-19')


if __name__ == '__main__':
    unittest.main()
