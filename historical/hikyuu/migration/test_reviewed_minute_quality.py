"""A reviewed QMT discrepancy is admitted only for its exact minute route."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from reviewed_minute_quality import verify_reviewed_minute_rows


class ReviewedMinuteQualityTests(unittest.TestCase):
    def setUp(self):
        self.rows = [
            dict(symbol='600000.SH', trade_date='2024-07-26',
                 bar_time=f'2024-07-26 09:{minute:02d}:00',
                 run_id='reviewed_run', quality_status='source_cross_period_mismatch',
                 source_row_hash=character * 64)
            for minute, character in ((35, 'a'), (40, 'b'))
        ]
        self.receipt = dict(status='BACKFILL_VERIFIED', run_id='reviewed_run',
            manifest_sha256='c' * 64,
            scope=dict(trade_date='20240726', symbols=['600000.SH'],
                       periods=['1m', '5m'], adjustments=['none']),
            audit=dict(status='PASS', ack_eligible=True,
                reconciliation=dict(
                    exact_signature_diff=dict(expected_only=0, actual_only=0),
                    route_rows={'1m/none': 2, '5m/none': 2},
                    source_quality_review=dict(
                        symbol='600000.SH', date='20240726',
                        quality_status='source_cross_period_mismatch',
                        manifest_sha256='c' * 64, changed_routes=[]))))

    def verify(self, rows=None, receipt=None, tamper=False, period='5m'):
        raw=json.dumps(receipt if receipt is not None else self.receipt).encode()
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, 'reviewed_run.json').write_bytes(raw + (b' ' if tamper else b''))
            with patch('reviewed_minute_quality.PINNED',
                       {'reviewed_run': hashlib.sha256(raw).hexdigest()}):
                return verify_reviewed_minute_rows(
                    self.rows if rows is None else rows, period, '2024-07-26', Path(directory))

    def test_exact_receipt_and_route_admits_original_rows(self):
        evidence=self.verify()
        self.assertEqual(evidence[0]['rows'], 2)
        self.assertEqual(evidence[0]['symbol'], '600000.SH')
        self.assertEqual(self.verify(period='1m')[0]['period'], '1m')
        self.assertEqual(verify_reviewed_minute_rows([], '5m', '2024-07-26'), [])

    def test_any_identity_or_route_change_stops(self):
        for key, value in [('trade_date', '2024-07-25'),
                           ('source_row_hash', 'not-a-hash'),
                           ('quality_status', 'suspended'),
                           ('run_id', 'unknown')]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.verify(rows=[dict(self.rows[0], **{key: value}), self.rows[1]])
        with self.assertRaises(ValueError):
            self.verify(rows=[self.rows[0], dict(self.rows[1], source_row_hash='a'*64)])

    def test_receipt_hash_scope_and_audit_are_required(self):
        with self.assertRaises(ValueError): self.verify(tamper=True)
        for change in (
            lambda r: r['scope'].update(periods=['1d']),
            lambda r: r['scope'].update(symbols=['600001.SH']),
            lambda r: r['audit'].update(ack_eligible=False),
            lambda r: r['audit']['reconciliation'].update(route_rows={'5m/none': 1}),
            lambda r: r['audit']['reconciliation'].update(
                exact_signature_diff={'expected_only': 1, 'actual_only': 0}),
            lambda r: r['audit']['reconciliation']['source_quality_review'].update(
                changed_routes=['5m_none']),
        ):
            receipt=json.loads(json.dumps(self.receipt))
            change(receipt)
            with self.assertRaises(ValueError): self.verify(receipt=receipt)


if __name__ == '__main__': unittest.main()
