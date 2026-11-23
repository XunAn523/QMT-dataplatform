import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from historical.hikyuu.ingest.inspect_terminal_market_universe import load_progress, sentinel
from historical.hikyuu.ingest.market_minute_contract import expected_quarters, expected_windows, load_plan


class MarketContractTests(unittest.TestCase):
    def plan(self):
        windows = expected_windows()
        return dict(schema='terminal-market-minute-plan-v1', status='FROZEN_PLAN_NOT_STARTED',
            production_writes=False, market_data_downloaded=False, period='1m', adjustment='none',
            fill_data=False, volume_policy='SOURCE_UNCHANGED', start='20220101', end='20240306',
            windows=windows, provisional_task_count=2 * len(windows),
            securities=[dict(symbol='000001.SH', category='index', type=2, valid=1),
                        dict(symbol='510300.SH', category='etf', type=5, valid=1)],
            policies=dict(index_volume='SOURCE_UNCHANGED', terminal_cache='DELETE_ONLY_AFTER_FULL_FILE_ACK',
                beijing_pre_exchange_history='DO_NOT_MERGE_PRE_LISTING_HISTORY',
                existing_keys='PRESERVE_IDENTICAL_OR_REVIEW_CONFLICT', empty_source='RECORD_UNRESOLVED',
                conversion_loss='RECORD_FOR_REVIEW'))

    def read(self, plan):
        raw = json.dumps(plan).encode()
        return load_plan(raw, hashlib.sha256(raw).hexdigest(), expected_count=2)

    def test_exact_reverse_range_and_source_units_are_required(self):
        plan = self.plan()
        self.assertEqual(self.read(plan)['windows'][0], dict(start='20240301', end='20240306'))
        self.assertEqual(len(plan['windows']), 27)
        plan['volume_policy'] = 'DIVIDE_BY_100'
        with self.assertRaises(ValueError):
            self.read(plan)

    def test_reverse_quarters_cover_the_same_range_without_gaps(self):
        quarters = expected_quarters()
        self.assertEqual(len(quarters), 9)
        self.assertEqual(quarters[0], dict(start='20240101', end='20240306'))
        self.assertEqual(quarters[-1], dict(start='20220101', end='20220331'))
        from datetime import datetime, timedelta
        for newer, older in zip(quarters, quarters[1:]):
            self.assertEqual(datetime.strptime(newer['start'], '%Y%m%d') - timedelta(days=1),
                             datetime.strptime(older['end'], '%Y%m%d'))

    def test_duplicate_or_category_mismatch_rejected(self):
        plan = self.plan()
        plan['securities'][1]['symbol'] = '000001.SH'
        with self.assertRaises(ValueError):
            self.read(plan)
        plan = self.plan()
        plan['securities'][1]['type'] = 2
        with self.assertRaises(ValueError):
            self.read(plan)

    def test_progress_resume_checks_order_and_complete_lines(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'observations.jsonl'
            path.write_text('{"code":"000001.SH"}\n', encoding='utf-8')
            self.assertEqual(len(load_progress(path, ['000001.SH', '510300.SH'])), 1)
            path.write_text('{"code":"000001.SH"}', encoding='utf-8')
            with self.assertRaises(ValueError):
                load_progress(path, ['000001.SH'])
            path.write_text('{"code":"510300.SH"}\n', encoding='utf-8')
            with self.assertRaises(ValueError):
                load_progress(path, ['000001.SH', '510300.SH'])

    def test_sentinel_rejects_missing_or_wrong_identity(self):
        class API:
            def get_instrument_detail(self, code):
                return {'InstrumentID': code[:6]}
        sentinel(API())
        class Bad:
            def get_instrument_detail(self, code):
                return None
        with self.assertRaises(RuntimeError):
            sentinel(Bad())


if __name__ == '__main__':
    unittest.main()
