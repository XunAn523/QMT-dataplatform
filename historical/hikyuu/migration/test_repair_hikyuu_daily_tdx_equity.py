"""Safety tests for the post-publish TDX equity replacement."""
import json
from pathlib import Path
import tempfile
import unittest

from repair_hikyuu_daily_tdx_equity import (
    DATES, EXPECTED_SOURCE, replacement_counts, scope_sql, validate_audit,
)


class DailyTdxEquityRepairTests(unittest.TestCase):
    def report(self):
        periods = {}
        for name, expected in EXPECTED_SOURCE.items():
            rows = [expected['rows'] // 5] * 5
            rows[-1] += expected['rows'] - sum(rows)
            periods[name] = {
                'source_rows': expected['rows'],
                'source_rows_by_market': expected['by_market'],
                'target_states': {'EXACT': 0, 'EMPTY': 0, 'CONFLICT': 5},
                'comparisons': [
                    {'day': day, 'source_rows': count,
                     'source_sha256': 'abcde'[index] * 64,
                     'target_sha256': 'f0123'[index] * 64}
                    for index, (day, count) in enumerate(zip(DATES, rows))],
            }
        return {
            'status': 'HIKYUU_DAILY_TDX_EQUITY_SOURCE_DIFFERENCES_NO_WRITES',
            'production_writes': False,
            'source_policy': 'HIKYUU_OFFICIAL_TDX_ALL_KLINES',
            'accepted_dates': DATES, 'equity_identities': 5577,
            'by_period': periods,
        }

    def test_reviewed_audit_shape_is_pinned(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            path = Path(directory)
            (path / 'report.json').write_text(
                json.dumps(self.report()), encoding='utf-8')
            report, digest = validate_audit(path)
            self.assertEqual(report['by_period']['1MIN']['source_rows'], 6676080)
            self.assertEqual(len(digest), 64)
            report['by_period']['1MIN']['source_rows'] += 1
            (path / 'report.json').write_text(json.dumps(report), encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'changed'):
                validate_audit(path)

    def test_desired_market_counts_replace_only_old_equity_slice(self):
        live = {'BJ': 100, 'SH': 200, 'SZ': 300}
        old = {'BJ': 10, 'SH': 20, 'SZ': 30}
        new = {'BJ': 9, 'SH': 18, 'SZ': 27}
        self.assertEqual(replacement_counts(live, old, new),
                         {'BJ': 99, 'SH': 198, 'SZ': 297})

    def test_scope_queries_separate_equities_from_preserved_rows(self):
        equity = scope_sql('min_k', '2026-10-16', 'equity')
        preserved = scope_sql('min_k', '2026-10-16', 'preserved')
        self.assertIn('INNER JOIN hku_base.stock', equity)
        self.assertIn('s.type IN (1,8,9,11)', equity)
        self.assertIn('LEFT ANTI JOIN', preserved)
        self.assertIn("hku_data.min_k", preserved)
        with self.assertRaisesRegex(ValueError, 'Unsafe'):
            scope_sql('factor_day', '2026-10-16', 'equity')


if __name__ == '__main__':
    unittest.main()
