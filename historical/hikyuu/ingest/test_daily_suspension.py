from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

import pandas as pd

from historical.hikyuu.ingest.collect_daily_market_candidate import collect_candidate
from historical.hikyuu.ingest.collect_terminal_sample import FIELDS
from historical.hikyuu.ingest.daily_ack_snapshot import compact, SnapshotPublisher, SnapshotReader
from historical.hikyuu.ingest.daily_automation import notify_once, summarize
from historical.hikyuu.ingest.daily_market_bundle import bundle_files, sha
from historical.hikyuu.ingest.daily_market_process_symbol import process_symbol
from historical.hikyuu.ingest.daily_run_result import run_outcome
from historical.hikyuu.ingest.daily_suspension import valid_tick
from historical.hikyuu.ingest.run_daily_market_worker import notice, publish_durable_notice
from historical.hikyuu.ingest.test_daily_packed_delivery import LocalSFTP
from historical.hikyuu.ingest.test_daily_market_process_symbol import FakeDB


class SuspensionTests(unittest.TestCase):
    def setUp(self):
        self.day = '2026-11-10'
        self.zone = timezone(timedelta(hours=8))
        self.at = datetime(2026, 11, 10, 15, 35, tzinfo=self.zone)
        self.tick = dict(time=1794294002000, openInt=1, volume=0, amount=0)
        self.api = Mock()
        self.api.get_full_tick.return_value = {'688798.SH': self.tick}
        labels = {'1w':'20261115', '1mon':'20261130', '1q':'20261231',
                  '1hy':'20261231', '1y':'20261231'}

        def get(fields, codes, **kwargs):
            label = labels.get(kwargs['period'])
            if label is None:
                return {codes[0]: pd.DataFrame(columns=FIELDS)}
            ms = int(datetime.strptime(label, '%Y%m%d').replace(tzinfo=self.zone).timestamp() * 1000)
            return {codes[0]: pd.DataFrame([dict(time=ms,open=12,high=13,low=11,close=12,
                                                   volume=100,amount=300)], index=[label])}
        self.api.get_market_data_ex.side_effect = get

    def capture(self):
        return collect_candidate(self.api, '688798.SH', self.day, self.at)

    def test_source_bundle_receipt_snapshot_and_notification(self):
        report, raw = self.capture()
        self.assertEqual(report['suspension_evidence']['openInt'], 1)
        files = bundle_files(report, raw)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            folder = Path(tmp) / 'source'
            folder.mkdir()
            for name, data in files.items():
                (folder / name).write_bytes(data)
            db = FakeDB()
            result = process_symbol(db, folder, sha(files['bundle.json']), Path(tmp)/'work',
                                    allowed_symbols={'688798.SH'}, calendar_check=lambda *_: True,
                                    lock_factory=lambda _: nullcontext(), allow_suspension=True)
            self.assertEqual(result['status'], 'SYMBOL_PARTIAL_REQUIRES_REVIEW')
            self.assertEqual(sum(p['status']=='SUSPENDED_NO_BARS' for p in result['periods']), 7)
            self.assertEqual(sum(p['status']=='VERIFIED' for p in result['periods']), 5)
            self.assertEqual(len(db.requests), 5)
            non_stock = process_symbol(FakeDB(), folder, sha(files['bundle.json']), Path(tmp)/'work2',
                                       allowed_symbols={'688798.SH'}, calendar_check=lambda *_: True,
                                       lock_factory=lambda _: nullcontext())
            self.assertEqual(sum(p['status']=='SOURCE_REVIEW_REQUIRED' for p in non_stock['periods']), 7)
            self.assertNotIn('suspension_evidence', non_stock)
            acknowledgement = notice(result, 'a'*64, sha(files['bundle.json']))
            self.assertEqual(acknowledgement['suspension_evidence'], report['suspension_evidence'])
            acknowledgements=Path(tmp)/'acks'
            publisher=SnapshotPublisher(acknowledgements,'a'*64,self.day)
            published=publish_durable_notice(acknowledgements,acknowledgement['bundle_sha256'],acknowledgement)
            publisher.add(acknowledgement['bundle_sha256'],published)
            publisher.flush()
            reader=SnapshotReader(LocalSFTP(),acknowledgements.as_posix(),'a'*64,self.day)
            reader.refresh()
            summary = summarize(dict(trade_day=self.day, holdings=['688798.SH'],
                                     securities=[dict(symbol='688798.SH', category='stock')]),
                                reader.entries, 'holdings')
            self.assertEqual((summary['verified'], summary['suspended'], summary['review']), (0, 1, 0))
            self.assertEqual(run_outcome(summary), 'COMPLETED_WITH_SUSPENSIONS')
            sender = Mock()
            notify_once(Path(tmp)/'notification', summary, 'test', sender)
            self.assertIn('停牌 1；待核查 0', sender.call_args.args[1])
            self.assertIn('688798.SH', sender.call_args.args[1])
            other = dict(trade_day=self.day,holdings=['688798.SH'],
                         securities=[dict(symbol='688798.SH',category='index')])
            self.assertEqual(summarize(other, {'a':compact(acknowledgement)}, 'holdings')['review'], 1)
            corrupt=dict(acknowledgement,suspension_evidence=dict(acknowledgement['suspension_evidence'],volume=1))
            plan=dict(trade_day=self.day,holdings=['688798.SH'],
                      securities=[dict(symbol='688798.SH',category='stock')])
            self.assertEqual(summarize(plan,{'a':compact(corrupt)},'holdings')['review'],1)

    def test_invalid_or_stale_snapshots_do_not_classify(self):
        for field, value in [('openInt', 17), ('openInt', 15), ('volume', 1),
                             ('amount', 1), ('time', 1794207602000), ('time', 0)]:
            with self.subTest(field=field, value=value):
                self.api.get_full_tick.return_value = {'688798.SH': dict(self.tick, **{field:value})}
                report, _ = self.capture()
                self.assertNotIn('suspension_evidence', report)

    def test_post_close_morning_tick_requires_instrument_confirmation(self):
        morning = int(datetime(2026,11,10,10,25,tzinfo=self.zone).timestamp()*1000)
        self.api.get_full_tick.return_value = {'688798.SH': dict(self.tick,time=morning)}
        self.api.get_instrument_detail.return_value = {'InstrumentStatus':4,'IsTrading':False}
        report, raw = self.capture()
        evidence = report['suspension_evidence']
        self.assertEqual((evidence['instrument_status'],evidence['is_trading']),(4,False))
        self.assertTrue(valid_tick(evidence,'688798.SH',self.day))
        bundle_files(report,raw)
        for detail in ({'InstrumentStatus':0,'IsTrading':False},
                       {'InstrumentStatus':4,'IsTrading':True},
                       {'InstrumentStatus':True,'IsTrading':False},
                       {'InstrumentStatus':4,'IsTrading':0},{}):
            with self.subTest(detail=detail):
                self.api.get_instrument_detail.return_value=detail
                self.assertNotIn('suspension_evidence',self.capture()[0])
        self.api.get_instrument_detail.return_value={'InstrumentStatus':4,'IsTrading':False}
        self.at=datetime(2026,11,10,15,29,tzinfo=self.zone)
        self.assertFalse(valid_tick(dict(evidence,captured_at=self.at.isoformat()),'688798.SH',self.day))
        self.at=datetime(2026,11,10,15,35,tzinfo=self.zone)
        self.api.get_full_tick.return_value={'688798.SH':dict(self.tick,time=morning-86400000)}
        self.assertNotIn('suspension_evidence',self.capture()[0])

    def test_partial_data_download_error_and_later_capture_are_not_suspensions(self):
        original = self.api.get_market_data_ex.side_effect
        def one_bar(fields, codes, **kwargs):
            if kwargs['period'] == '1m':
                return {codes[0]: pd.DataFrame([dict(time=1,open=1,high=1,low=1,close=1,
                                                      volume=1,amount=1)],index=['20261110100000'])}
            return original(fields, codes, **kwargs)
        self.api.get_market_data_ex.side_effect = one_bar
        self.assertNotIn('suspension_evidence', self.capture()[0])
        self.api.get_market_data_ex.side_effect = original
        self.api.download_history_data.side_effect = RuntimeError('failed')
        self.assertNotIn('suspension_evidence', self.capture()[0])
        self.api.download_history_data.side_effect = None
        self.at += timedelta(days=1)
        self.assertNotIn('suspension_evidence', self.capture()[0])

    def test_corrupt_evidence_and_long_period_errors_remain_review(self):
        report, raw = self.capture()
        report['suspension_evidence']['volume'] = 1
        with self.assertRaisesRegex(ValueError, 'Invalid suspension evidence'):
            bundle_files(report, raw)
        report, raw = self.capture()
        item = next(item for item in report['periods'] if item['period'] == '1m')
        raw[item['file']] += b'20261110100000,1,1,1,1,1,1,1\n'
        item['sha256'] = hashlib.sha256(raw[item['file']]).hexdigest()
        with self.assertRaisesRegex(ValueError, 'source is not empty'):
            bundle_files(report, raw)
        self.assertFalse(valid_tick(None, '688798.SH', self.day))
        receipt = dict(code='688798.SH', status='SYMBOL_PARTIAL_REQUIRES_REVIEW',
                       suspension_evidence=dict(code='688798.SH',trade_day=self.day,
                                                captured_at=self.at.isoformat(),**self.tick),
                       periods=[dict(table=t, status='SUSPENDED_NO_BARS') for t in
                                ('min_k','min5_k','min15_k','min30_k','min60_k','hour2_k','day_k')]
                               + [dict(table=t,status='VERIFIED') for t in
                                  ('week_k','month_k','quarter_k','halfyear_k','year_k')])
        receipt['periods'][-1]['status'] = 'REVIEW_REQUIRED'
        plan = dict(trade_day=self.day,holdings=['688798.SH'],securities=[dict(symbol='688798.SH',category='stock')])
        self.assertEqual(summarize(plan, {'x':receipt}, 'holdings')['review'], 1)


if __name__ == '__main__':
    unittest.main()
