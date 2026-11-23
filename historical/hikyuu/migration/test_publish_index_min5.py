"""5-minute index live publish tests."""
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from preflight_index_min5_import import EXPECTED_ROWS_BY_MARKET
from publish_index_min5 import (
    EXPECTED_BATCHES, EXPECTED_HASHES, EXPECTED_IDENTITIES, EXPECTED_INSERTED,
    EXPECTED_STAGE_PROGRESS, MINUTE_WRITER_LOCK, TOTAL_BATCHES, client_verify,
    batch_marker_contract, console, insert_sql, validate_stage_build)


class IndexMin5PublishTests(unittest.TestCase):
    def stage_fixture(self, root):
        children = {}
        for market in ('BJ', 'SH', 'SZ'):
            path = root.parent / ('child-' + market.lower())
            path.mkdir()
            receipts = []
            for batch in range(EXPECTED_BATCHES[market]):
                inserted = batch < EXPECTED_INSERTED[market]
                rows = (EXPECTED_ROWS_BY_MARKET[market]
                        if EXPECTED_BATCHES[market] == 1 else 1 if inserted else 0)
                receipts.append(dict(
                    batch=batch, rows=rows,
                    status='INSERTED_AND_VERIFIED' if inserted else 'EMPTY_SOURCE'))
            if EXPECTED_BATCHES[market] > 1:
                receipts[0]['rows'] += (EXPECTED_ROWS_BY_MARKET[market]
                                        - EXPECTED_INSERTED[market])
            report = dict(
                status='INDEX_5MIN_STAGE_MARKET_BUILT_AND_EXACTLY_VERIFIED',
                production_writes=True, market=market,
                source_rows=EXPECTED_ROWS_BY_MARKET[market],
                source_identities=EXPECTED_IDENTITIES[market],
                completed_batches=EXPECTED_BATCHES[market],
                inserted_batches=EXPECTED_INSERTED[market], reused_batches=0,
                market_rowbinary_sha256=EXPECTED_HASHES[market],
                stage_rows_by_market=EXPECTED_STAGE_PROGRESS[market],
                report_directory=str(path))
            (path / 'report.json').write_text(json.dumps(report), encoding='utf-8')
            (path / 'batch-receipts.json').write_text(
                json.dumps(receipts), encoding='utf-8')
            children[market] = str(path)
        report = dict(
            status='INDEX_5MIN_STAGE_ALL_MARKETS_BUILT_AND_FULLY_VERIFIED',
            production_writes=True, source_rows=sum(EXPECTED_ROWS_BY_MARKET.values()),
            completed_batches=74, inserted_batches=73, reused_batches=0,
            empty_batches=1, stage_rows_by_market=EXPECTED_ROWS_BY_MARKET,
            market_rowbinary_sha256=EXPECTED_HASHES,
            market_report_directories=children, report_directory=str(root))
        (root / 'report.json').write_text(json.dumps(report), encoding='utf-8')
        return report

    def test_stage_build_and_child_receipts_are_pinned(self):
        with tempfile.TemporaryDirectory() as tmp, \
                patch('publish_index_min5.STAGE_BUILD', Path(tmp) / 'all'):
            root = Path(tmp) / 'all'
            root.mkdir()
            report = self.stage_fixture(root)
            self.assertEqual(validate_stage_build(root), report)

    def test_changed_child_receipt_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp, \
                patch('publish_index_min5.STAGE_BUILD', Path(tmp) / 'all'):
            root = Path(tmp) / 'all'
            root.mkdir()
            report = self.stage_fixture(root)
            child = Path(report['market_report_directories']['BJ'])
            receipts = json.loads((child / 'batch-receipts.json').read_text())
            receipts[0]['rows'] += 1
            (child / 'batch-receipts.json').write_text(json.dumps(receipts))
            with self.assertRaisesRegex(ValueError, 'market build changed'):
                validate_stage_build(root)

    def test_insert_sql_is_fixed_append_from_stage(self):
        sql = insert_sql([('BJ', '899050')])
        self.assertIn('INSERT INTO hku_data.min5_k', sql)
        self.assertIn('FROM hku_data.index_min5_stage_20261016', sql)
        self.assertIn("(('BJ','899050'))", sql)
        for word in ('DELETE', 'DROP', 'ALTER', 'TRUNCATE', 'UPDATE'):
            self.assertNotIn(word, sql)

    def test_expected_contract_covers_all_markets(self):
        self.assertEqual(set(EXPECTED_HASHES), {'BJ', 'SH', 'SZ'})
        self.assertEqual(TOTAL_BATCHES, 74)
        self.assertEqual(MINUTE_WRITER_LOCK.name, 'minute-production-writer.lock')

    def test_batch_marker_pins_source_and_stage_build(self):
        marker = batch_marker_contract(
            'BJ', 0, [('BJ', '899050')], 2, 74, 'a' * 64)
        self.assertEqual(marker['identities'], [['BJ', '899050']])
        self.assertEqual(marker['rows'], 2)
        self.assertEqual(marker['bytes'], 74)
        self.assertEqual(marker['source_sha256'], 'a' * 64)
        self.assertIn('all_ra1uhp8h', marker['stage_build'])

    def test_client_sample_rejects_unapproved_table(self):
        with self.assertRaisesRegex(ValueError, 'Unsafe'):
            client_verify(None, None, None, 'other_table', 'day-preflight')

    def test_client_sample_compares_all_three_markets(self):
        expected = [dict(market=market, code=code, date=1, open=1, high=1,
                         low=1, close=1, amount=1, volume=1)
                    for market, code in [('BJ', '899050'), ('SH', '000001'),
                                         ('SZ', '399001')]]
        actual = [dict(table='min5_k', market=market, code=code)
                  for market, code in [('BJ', '899050'), ('SH', '000001'),
                                       ('SZ', '399001')]]
        db = Mock(host='127.0.0.1')
        db.rows.return_value = expected

        def run_worker(args, input, **_kwargs):
            self.assertEqual(
                args[:6], ['sudo', '-n', '-H', '-u', 'xuanling', '--'])
            payload = json.loads(input)
            self.assertEqual(Path(payload['out']).name, 'client-min5-live')
            Path(payload['out'], 'client-rows.json').write_text(
                json.dumps(actual), encoding='utf-8')
            return SimpleNamespace(returncode=0, stdout='ok', stderr='')

        with tempfile.TemporaryDirectory() as tmp, \
                patch('publish_index_min5.subprocess.run', side_effect=run_worker), \
                patch('publish_index_min5.compare_client') as compare:
            rows = client_verify(
                db, {'usr': 'reader', 'pwd': 'secret'}, Path(tmp),
                'min5_k', 'min5-live')
        self.assertEqual(rows, 3)
        compare.assert_called_once_with({'min5_k': expected}, actual)
        self.assertIn('FROM hku_data.min5_k', db.rows.call_args.args[0])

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
