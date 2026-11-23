"""Tests for read-only TDX comparison of accepted daily equity rows."""
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import audit_hikyuu_daily_tdx_equity_source as task


class TdxEquitySourceAuditTests(unittest.TestCase):
    def test_audit_compares_each_pinned_period_day_without_writes(self):
        periods = [dict(name='DAY')]
        capture = dict(
            source_requests=2, source_workers=2,
            files=[dict(day='2026-10-16', rows=2, sha256='a' * 64,
                        rows_by_market={'SH': 1, 'SZ': 1})])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, \
                mock.patch.object(task, 'tdx_dates_ready', return_value=True), \
                mock.patch.object(task, 'capture_equity_period',
                                  return_value=capture) as collector, \
                mock.patch.object(task, 'equity_target_state',
                                  return_value={'state': 'CONFLICT',
                                                'sha256': 'b' * 64}):
            result = task.audit(
                object(), object(), Path(directory), ['2026-10-16'],
                periods, [('SH', '600000', 1), ('SZ', '000001', 1)], workers=2)
        self.assertEqual(result['DAY']['source_rows'], 2)
        self.assertEqual(result['DAY']['source_rows_by_market'],
                         {'BJ': 0, 'SH': 1, 'SZ': 1})
        self.assertEqual(result['DAY']['target_states']['CONFLICT'], 1)
        collector.assert_called_once()
        self.assertEqual(collector.call_args.kwargs['workers'], 2)

    def test_incomplete_tdx_sessions_stop_before_collection(self):
        with mock.patch.object(task, 'tdx_dates_ready', return_value=False), \
                mock.patch.object(task, 'capture_equity_period') as collector:
            with self.assertRaisesRegex(ValueError, 'incomplete'):
                task.audit(object(), object(), Path.cwd(), ['2026-10-16'],
                           [dict(name='DAY')], [('SH', '600000', 1)])
        collector.assert_not_called()


if __name__ == '__main__':
    unittest.main()
