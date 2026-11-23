import unittest

from historical.hikyuu.ingest.recent_market_reconcile import LONG_TABLES, TABLES
from historical.hikyuu.ingest.recent_market_window import ClosedWindow, RecentWindow, classify, classify_closed


class RecentWindowTests(unittest.TestCase):
    def result(self):
        return dict(schema='terminal-daily-symbol-result-v1', status='SYMBOL_PARTIAL_REQUIRES_REVIEW',
                    plan_sha256='a'*64, trade_day='2026-10-28', code='600900.SH', bundle_sha256='b'*64,
                    production_writes=True, cache_cleanup_authorized=False,
                    periods=[dict(table=table, status='PERIOD_VERIFIED') for table in TABLES]
                            + [dict(table=table, status='HISTORICAL_LONG_PERIOD_NOT_EVALUATED')
                               for table in LONG_TABLES])

    def test_seven_period_ack_is_never_mislabeled_as_all_twelve_verified(self):
        value = self.result()
        self.assertEqual(classify(value), 'ACK_SEVEN_PERIODS_MATCHED_LONG_PENDING')
        window = RecentWindow('a'*64, '2026-10-28', 2, lambda _: value, lambda: None, lambda _: None)
        window.add('600900.SH', 'b'*64)
        self.assertEqual(window.poll(), 1)
        self.assertEqual(window.counts['ACK_SEVEN_PERIODS_MATCHED_LONG_PENDING'], 1)
        self.assertEqual(len(window.pending), 0)

    def test_conflict_or_unknown_write_is_retained_as_review(self):
        value = self.result()
        value['periods'][0]['status'] = 'TARGET_REQUIRES_REVIEW'
        self.assertEqual(classify(value), 'ACK_REQUIRES_REVIEW')
        value = self.result()
        value['production_writes'] = 'UNKNOWN'
        self.assertEqual(classify(value), 'ACK_REQUIRES_REVIEW')

    def test_closed_result_never_claims_preserved_legacy_bars_were_source_verified(self):
        value = self.result()
        value['periods'] = [dict(table='week_k', period_end='2026-10-25', status='PERIOD_VERIFIED'),
                            dict(table='month_k', period_end='2026-10-31', status='EXISTING_PERIOD_PRESERVED_UNVERIFIED')]
        expected = {('week_k', '2026-10-25'), ('month_k', '2026-10-31')}
        self.assertEqual(classify_closed(value, expected), 'ACK_CLOSED_PROCESSED_EXISTING_PRESERVED')
        window = ClosedWindow('a'*64, '2026-10-28', 2, lambda _:value, lambda:None, lambda _:None,
                              expected_periods=lambda _:expected)
        window.add('600900.SH', 'b'*64)
        self.assertEqual(window.poll(), 1)
        value['periods'][0]['status'] = 'DAILY_SOURCE_REQUIRES_REVIEW'
        self.assertEqual(classify_closed(value, expected), 'ACK_CLOSED_REQUIRES_REVIEW')
        value['periods'] = value['periods'][:1]
        with self.assertRaisesRegex(ValueError, 'inventory'):
            classify_closed(value, expected)
        value['periods'].append(dict(value['periods'][0]))
        with self.assertRaisesRegex(ValueError, 'inventory'):
            classify_closed(value, expected)


if __name__ == '__main__':
    unittest.main()
