import unittest

from historical.hikyuu.ingest.daily_market_backpressure import DeliveryWindow
from historical.hikyuu.ingest.market_daily_schedule import PERIODS


class DeliveryWindowTests(unittest.TestCase):
    def setUp(self):
        self.sha='a'*64
        self.values={}
        self.events=[]
        self.window=DeliveryWindow(self.sha,'2026-11-04',2,self.values.get,lambda:None,self.events.append)

    def result(self,code,digest,status='SYMBOL_VERIFIED'):
        return dict(schema='terminal-daily-symbol-result-v1',plan_sha256=self.sha,trade_day='2026-11-04',
                    code=code,bundle_sha256=digest,status=status,cache_cleanup_authorized=False,
                    production_writes=True,periods=[dict(table=t,status='VERIFIED') for t,_ in PERIODS])

    def test_release_only_matching_verified_results(self):
        one,two='1'*64,'2'*64
        self.window.add('000001.SH',one)
        self.window.add('301118.SZ',two)
        self.values[two]=self.result('301118.SZ',two)
        self.assertEqual(self.window.poll(),1)
        self.assertEqual(self.window.pending,{one:'000001.SH'})
        self.assertEqual(self.window.counts['ACK_VERIFIED'],1)
        self.values[one]=self.result('301118.SZ',one)
        with self.assertRaisesRegex(ValueError,'Invalid daily server result'): self.window.poll()

    def test_verified_result_requires_all_periods(self):
        digest='1'*64
        self.window.add('000001.SH',digest)
        self.values[digest]=dict(self.result('000001.SH',digest),periods=[])
        with self.assertRaisesRegex(ValueError,'Invalid verified'): self.window.poll()
        self.assertIn(digest,self.window.pending)

    def test_partial_result_frees_capacity_but_is_reported(self):
        digest='1'*64
        self.window.add('000001.SH',digest)
        self.values[digest]=self.result('000001.SH',digest,'SYMBOL_PARTIAL_REQUIRES_REVIEW')
        self.assertEqual(self.window.poll(),1)
        self.assertEqual(self.window.counts['ACK_REQUIRES_REVIEW'],1)
        self.assertEqual(self.events[0]['status'],'ACK_REQUIRES_REVIEW')

    def test_verified_reconciled_write_requires_explicit_recovery_evidence(self):
        digest='1'*64
        self.window.add('000001.SH',digest)
        result=self.result('000001.SH',digest)
        result['production_writes']='UNKNOWN'
        self.values[digest]=result
        with self.assertRaisesRegex(ValueError,'Invalid verified'):
            self.window.poll()
        result['periods'][0]['recovered_from_unknown_outcome']=True
        self.assertEqual(self.window.poll(),1)
        self.assertEqual(self.window.counts['ACK_VERIFIED'],1)

    def test_stalled_ack_leaves_delivery_pending(self):
        now=[0]
        def sleep(seconds): now[0]+=seconds
        window=DeliveryWindow(self.sha,'2026-11-04',1,lambda _:None,lambda:None,lambda _:None,
                              clock=lambda:now[0],sleep=sleep,stall_seconds=4)
        window.add('000001.SH','1'*64)
        with self.assertRaises(TimeoutError): window.wait()
        self.assertEqual(len(window.pending),1)

    def test_long_disconnection_is_not_counted_as_ack_stall(self):
        now=[0]; digest='1'*64; calls=[]
        def read(_):
            calls.append(True)
            if len(calls)==1:
                now[0]+=1800
                return None
            return self.result('000001.SH',digest)
        def sleep(seconds): now[0]+=seconds
        window=DeliveryWindow(self.sha,'2026-11-04',1,read,lambda:None,lambda _:None,
                              clock=lambda:now[0],sleep=sleep,stall_seconds=900,
                              exclude_blocked_polls=True)
        window.add('000001.SH',digest)
        window.wait()
        self.assertEqual(window.counts['ACK_VERIFIED'],1)


if __name__=='__main__': unittest.main()
