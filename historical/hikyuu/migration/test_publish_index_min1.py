"""1-minute index live publish tests."""
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from audit_index_min1_stage_full import EXPECTED, EXPECTED_STAGE_ROWS
from publish_index_min1 import (
    EXPECTED_HASHES, MINUTE_WRITER_LOCK, TOTAL_BATCHES, client_verify, console,
    insert_sql, validate_stage_audit)


class IndexMin1PublishTests(unittest.TestCase):
    def test_stage_audit_receipt_is_pinned(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            report = dict(
                status='INDEX_1MIN_STAGE_FULL_EXACTLY_VERIFIED_NO_WRITES',
                production_writes=False,
                stage_rows_by_market=EXPECTED_STAGE_ROWS,
                live_rows_by_market={'BJ': 0, 'SH': 0, 'SZ': 0},
                market_rowbinary_sha256=EXPECTED_HASHES,
                total_stage_rows=sum(EXPECTED_STAGE_ROWS.values()),
                index_identities=575, report_directory=str(path))
            (path / 'report.json').write_text(json.dumps(report), encoding='utf-8')
            self.assertEqual(validate_stage_audit(path), report)

    def test_insert_sql_is_fixed_append_from_stage(self):
        sql = insert_sql([('BJ', '899050')])
        self.assertIn('INSERT INTO hku_data.min_k', sql)
        self.assertIn('FROM hku_data.index_min1_stage_20261016', sql)
        self.assertIn("(('BJ','899050'))", sql)
        self.assertNotIn('DELETE', sql)
        self.assertNotIn('DROP', sql)
        self.assertNotIn('ALTER', sql)

    def test_expected_hashes_cover_all_markets(self):
        self.assertEqual(set(EXPECTED_HASHES), {'BJ', 'SH', 'SZ'})
        self.assertEqual(EXPECTED_HASHES,
                         {market: value['sha256'] for market, value in EXPECTED.items()})
        self.assertEqual(TOTAL_BATCHES, 74)
        self.assertEqual(MINUTE_WRITER_LOCK.name, 'minute-production-writer.lock')

    def test_client_sample_rejects_unapproved_table(self):
        with self.assertRaisesRegex(ValueError, 'Unsafe'):
            client_verify(None, None, None, 'other_table', 'day-preflight')

    def test_client_sample_compares_all_three_markets(self):
        expected = [dict(market=market, code=code, date=1, open=1, high=1,
                         low=1, close=1, amount=1, volume=1)
                    for market, code in [('BJ', '899050'), ('SH', '000001'),
                                         ('SZ', '399001')]]
        actual = [dict(table='day_k', market=market, code=code)
                  for market, code in [('BJ', '899050'), ('SH', '000001'),
                                       ('SZ', '399001')]]
        db = Mock(host='127.0.0.1')
        db.rows.return_value = expected

        def run_worker(args, input, **_kwargs):
            self.assertEqual(
                args[:6], ['sudo', '-n', '-H', '-u', 'xuanling', '--'])
            payload = json.loads(input)
            self.assertEqual(Path(payload['out']).name, 'client-day-preflight')
            Path(payload['out'], 'client-rows.json').write_text(
                json.dumps(actual), encoding='utf-8')
            return SimpleNamespace(returncode=0, stdout='ok', stderr='')

        with tempfile.TemporaryDirectory() as tmp, \
                patch('publish_index_min1.subprocess.run', side_effect=run_worker), \
                patch('publish_index_min1.compare_client') as compare:
            rows = client_verify(
                db, {'usr': 'reader', 'pwd': 'secret'}, Path(tmp),
                'day_k', 'day-preflight')
        self.assertEqual(rows, 3)
        compare.assert_called_once_with({'day_k': expected}, actual)
        self.assertIn("FROM hku_data.day_k", db.rows.call_args.args[0])

    def test_console_is_compact(self):
        report = dict(status='OK', production_writes=True, source_rows=1,
                      live_rows_by_market={'BJ': 1},
                      batch_receipts=[{'large': 'omitted'}],
                      report_directory='/tmp/run')
        stream = io.StringIO()
        with patch('sys.stdout', stream):
            console(report)
        output = json.loads(stream.getvalue())
        self.assertNotIn('batch_receipts', output)
        self.assertEqual(output['source_rows'], 1)


if __name__ == '__main__':
    unittest.main()
