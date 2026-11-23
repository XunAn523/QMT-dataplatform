"""Tests for the K-line source provenance audit."""
from unittest.mock import Mock, patch
import unittest

from audit_hikyuu_kline_source_quality import (
    MAC_RAW_ROOT, classify_day_index, compact_period, tdx_only_index_rows,
    under,
)


class HikyuuKlineSourceQualityTests(unittest.TestCase):
    def test_day_rows_are_classified_by_direct_payload_evidence(self):
        tdx = {
            ('SH', '000001', 1): {'close': 10},
            ('SH', '000001', 2): {'close': 20},
            ('SH', '000001', 3): {'close': 30},
        }
        archive = {
            ('SH', '000001', 2): {'close': 21},
            ('SH', '000001', 4): {'close': 40},
        }
        target = {
            ('SH', '000001', 1): {'close': 10},
            ('SH', '000001', 2): {'close': 21},
            ('SH', '000001', 3): {'close': 31},
            ('SH', '000001', 4): {'close': 40},
            ('SH', '000001', 5): {'close': 50},
        }
        result = classify_day_index(tdx, archive, target)
        self.assertEqual(result['counts'], {
            'MAC_MATCH_TDX_CONFLICT': 1,
            'MAC_ONLY': 1,
            'TDX_EXACT': 1,
            'UNPROVEN': 1,
            'UNPROVEN_TDX_CONFLICT': 1,
        })
        self.assertEqual(result['missing_tdx_rows'], 0)

    def test_missing_tdx_row_is_detected(self):
        key = ('BJ', '899050', 1)
        result = classify_day_index({key: {'close': 1}}, {}, {})
        self.assertEqual(result['missing_tdx_rows'], 1)

    def test_mac_raw_boundary_rejects_similar_prefix(self):
        self.assertTrue(under(str(MAC_RAW_ROOT / 'split_增量/x.h5'), MAC_RAW_ROOT))
        self.assertFalse(under(str(MAC_RAW_ROOT) + '_copy/x.h5', MAC_RAW_ROOT))

    def test_compact_period_balances_sources(self):
        value = compact_period(100, 20, 3, 2)
        self.assertEqual(value['live_rows'], 125)
        self.assertEqual(value['mac_archive_rows'], 3)
        self.assertEqual(value['unproven_rows'], 2)

    @patch('audit_hikyuu_kline_source_quality.audit_tdx_only_indices')
    def test_tdx_only_index_audit_receives_daily_release(self, audit):
        audit.return_value = {
            'DAY': {'rows': 11},
            '1MIN': {'rows': 22},
            '5MIN': {'rows': 33},
        }
        db = Mock()
        keys = [('SH', '000001')]
        replacement = {'receipt': 'replacement'}
        daily_release = {'releases': ['daily']}

        verification, rows = tdx_only_index_rows(
            db, keys, replacement, daily_release)

        audit.assert_called_once_with(db, keys, replacement, daily_release)
        self.assertIs(verification, audit.return_value)
        self.assertEqual(rows, {'DAY': 11, '1MIN': 22, '5MIN': 33})


if __name__ == '__main__':
    unittest.main()
