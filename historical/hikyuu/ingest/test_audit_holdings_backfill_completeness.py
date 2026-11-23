import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock
from historical.hikyuu.ingest import audit_holdings_backfill_completeness as audit
from historical.hikyuu.ingest.run_terminal_holdings_backfill import save


class CompletionAuditTests(unittest.TestCase):
    def test_reference_fingerprint_is_order_independent(self):
        self.assertEqual(audit.calendar_digest({'2020-01-03', '2020-01-02'}),
                         audit.calendar_digest(['2020-01-02', '2020-01-03']))

    def test_intraday_comparison_separates_price_volume_amount_and_labels(self):
        minute = dict(day='2020-01-02', n=241, unique_times=241, unique_labels=241,
            outside_labels=0, minute_open=100, minute_high=110, minute_low=90, minute_close=105,
            minute_volume=1000, minute_amount=10000)
        daily = dict(day='2020-01-02', open=100, high=110, low=90, close=105, volume=1000, amount=10100)
        result = audit.compare_days([minute], [daily])
        self.assertEqual(result['ohlc'], [])
        self.assertEqual(result['volume'], [])
        self.assertEqual(result['amount'][0]['delta'], -100)
        self.assertEqual(result['label'], [])
        self.assertEqual(audit.compare_days([dict(minute, unique_labels=240)], [daily])['label'], ['2020-01-02'])

    def test_receipt_aggregate_checks_source_reconciliation(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
            root = Path(temp)
            row = dict(code='600519.SH', start='20240301', end='20240306', status='MINUTE_CHUNK_VERIFIED',
                bundle_sha256='a'*64, source_rows=3, inserted_rows=2, identical_rows=1,
                encoding_loss_rows=0, source_quality_outlier_rows=2)
            save(root/'one'/'completed.json', row)
            result = audit.receipt_audit(root, {'600519.SH'})
            self.assertEqual(result['receipts'], 1)
            self.assertEqual(result['quality_outlier_rows'], 2)
            self.assertEqual(result['invalid'], [])

    def test_database_query_audits_actual_labels_and_daily_aggregate(self):
        baseline = [{'label': f'{i // 60:02d}:{i % 60:02d}'} for i in range(241)]
        minute = dict(day='2020-01-02', n=241, unique_times=241, unique_labels=241,
            outside_labels=0, minute_open=100, minute_high=110, minute_low=90, minute_close=105,
            minute_volume=1000, minute_amount=10000)
        daily = dict(day='2020-01-02', open=100, high=110, low=90, close=105, volume=1000, amount=10000)
        db = Mock()
        db.rows.side_effect = [baseline, [minute], [daily]]
        result = audit.audit_database(db, ['600519.SH'])
        self.assertEqual(result[0]['trading_days'], 1)
        self.assertEqual(result[0]['label'], [])
        self.assertIn('NOT IN (', db.rows.call_args_list[1].args[0])


if __name__ == '__main__':
    unittest.main()
