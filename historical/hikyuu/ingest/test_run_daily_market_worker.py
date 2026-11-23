import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS
from historical.hikyuu.ingest.run_daily_market_worker import activity, notice, pending, select_batch, publish_durable_notice
from historical.hikyuu.ingest.run_terminal_minute_worker import atomic_notice


class DailyWorkerTests(unittest.TestCase):
    def test_old_suspension_notice_is_preserved_on_replay(self):
        digest='b'*64
        result=dict(status='SYMBOL_PARTIAL_REQUIRES_REVIEW',code='688798.SH',trade_day='2026-11-10',
                    periods=[],suspension_evidence={'code':'688798.SH'})
        current=notice(result,'a'*64,digest)
        legacy={k:v for k,v in current.items() if k!='suspension_evidence'}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            directory=Path(tmp)
            atomic_notice(directory,digest,legacy)
            self.assertEqual(publish_durable_notice(directory,digest,current),legacy)
            self.assertEqual(json.loads((directory/(digest+'.json')).read_text()),legacy)
            with self.assertRaisesRegex(ValueError,'differs'):
                publish_durable_notice(directory,digest,dict(current,code='600519.SH'))

    def test_new_suspension_notice_preserves_evidence_on_replay(self):
        digest='b'*64
        result=dict(status='SYMBOL_PARTIAL_REQUIRES_REVIEW',code='688798.SH',trade_day='2026-11-10',
                    periods=[],suspension_evidence={'code':'688798.SH'})
        current=notice(result,'a'*64,digest)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            self.assertEqual(publish_durable_notice(Path(tmp),digest,current),current)
            self.assertEqual(publish_durable_notice(Path(tmp),digest,current),current)
    def test_pending_prioritizes_available_holdings(self):
        plan=dict(trade_day='2026-11-04',holdings=list(HOLDINGS),
                  securities=[dict(symbol=code) for code in list(HOLDINGS)+['000001.SH']])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp)
            for code in ('000001.SH',HOLDINGS[1],HOLDINGS[0]):
                payload=json.dumps(dict(schema='terminal-daily-market-bundle-v1',code=code,
                                        trade_day='2026-11-04')).encode()
                digest=hashlib.sha256(payload).hexdigest()
                folder=root/('sample_'+digest[:24])
                folder.mkdir()
                (folder/'bundle.json').write_bytes(payload)
            queue=pending(root,plan,set())
            self.assertEqual([item['code'] for item in queue],[HOLDINGS[0],HOLDINGS[1],'000001.SH'])
            remaining=pending(root,plan,{queue[0]['folder'].name})
            self.assertEqual([item['code'] for item in remaining],[HOLDINGS[1],'000001.SH'])

    def test_notice_is_stable_on_delivery_replay(self):
        result=dict(status='SYMBOL_VERIFIED',code='600519.SH',trade_day='2026-11-04',phase='HOLDINGS',
                    calendar_evidence_sha256='c'*64,periods=[dict(table='min_k',status='VERIFIED',production_writes=True)],
                    production_writes_this_delivery=True)
        first=notice(result,'a'*64,'b'*64)
        replay=notice(dict(result,production_writes_this_delivery=False,delivery_replay=True),'a'*64,'b'*64)
        self.assertEqual(first,replay)
        self.assertTrue(first['production_writes'])
        self.assertFalse(first['cache_cleanup_authorized'])

    def test_uncertain_dispatch_is_not_reported_as_no_write(self):
        result=dict(status='SYMBOL_REQUIRES_REVIEW',code='600519.SH',trade_day='2026-11-04',
                    production_writes='UNKNOWN',error_type='RuntimeError')
        acknowledgement=notice(result,'a'*64,'b'*64)
        self.assertEqual(acknowledgement['production_writes'],'UNKNOWN')
        self.assertEqual(acknowledgement['error_type'],'RuntimeError')

    def test_activity_does_not_count_prior_delivery_replay_as_new_work(self):
        result=dict(periods=[dict(inserted_this_run=12,mutations_this_run=1)])
        self.assertEqual(activity(result),dict(inserted_this_run=12,mutations_this_run=1,delivery_replay=False))
        self.assertEqual(activity(dict(result,delivery_replay=True)),
                         dict(inserted_this_run=0,mutations_this_run=0,delivery_replay=True))

    def test_remaining_phase_excludes_holdings_and_batches_at_most_32(self):
        plan=dict(holdings=[HOLDINGS[0]])
        queue=[dict(code=HOLDINGS[0])]+[dict(code=f'{i:06}.SH') for i in range(40)]
        self.assertEqual(select_batch(queue,plan,'all'),queue[:32])
        self.assertEqual(select_batch(queue,plan,'remaining'),queue[1:33])
        with self.assertRaises(ValueError): select_batch(queue,plan,'unexpected')


if __name__=='__main__':unittest.main()
