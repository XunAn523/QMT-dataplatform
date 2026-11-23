import unittest
from unittest.mock import Mock
from historical.hikyuu.ingest.market_daily_schedule import PERIODS

from historical.hikyuu.ingest.daily_market_supplement_coordinator import run, summarize


class SupplementCoordinatorTests(unittest.TestCase):
    def setUp(self):
        self.manifest=dict(symbols=['920085.BJ'],plan_sha256='a'*64)
        self.index='b'*64

    def test_completes_only_after_receiver_is_drained(self):
        events=[]
        worker=Mock()
        worker.poll.return_value=None
        worker.terminate.side_effect=lambda:events.append('terminate')
        worker.wait.side_effect=lambda:events.append('wait')
        snapshots=Mock(side_effect=[{}, {'x':dict(code='920085.BJ',status='SYMBOL_VERIFIED')}])
        result=run(self.index,self.manifest,snapshot=snapshots,
                   start_worker=lambda _:worker,write_lease=lambda *_:events.append('lease'),
                   clear_lease=lambda *_:events.append('clear'),
                   finish=lambda *args:events.append('finish') or args[-1],
                   stopped=lambda:False,deadline=200,clock=lambda:100,sleep=lambda _:None)
        self.assertEqual((result['verified'],result['pending']),(1,0))
        self.assertEqual(events,['lease','clear','terminate','wait','finish'])

    def test_timeout_preserves_pending_and_stops_worker(self):
        worker=Mock()
        worker.poll.return_value=None
        now=[100]
        def sleep(seconds): now[0]+=seconds
        result=run(self.index,self.manifest,snapshot=lambda:{},start_worker=lambda _:worker,
                   write_lease=Mock(),clear_lease=Mock(),finish=Mock(),stopped=lambda:False,
                   deadline=121,clock=lambda:now[0],sleep=sleep)
        self.assertEqual(result['status'],'SUPPLEMENT_DEFERRED')
        self.assertEqual(result['pending'],1)
        worker.terminate.assert_called_once()
        worker.wait.assert_called_once()

    def test_lease_cleanup_error_never_leaves_receiver_running(self):
        worker=Mock()
        worker.poll.return_value=None
        with self.assertRaises(OSError):
            run(self.index,self.manifest,snapshot=lambda:{},start_worker=lambda _:worker,
                write_lease=Mock(side_effect=ValueError()),clear_lease=Mock(side_effect=OSError()),
                finish=Mock(),stopped=lambda:False,deadline=200,clock=lambda:100,sleep=Mock())
        worker.terminate.assert_called_once()
        worker.wait.assert_called_once()

    def test_review_is_final_but_not_counted_as_verified(self):
        result=summarize(['920085.BJ'],{'x':dict(code='920085.BJ',status='SYMBOL_PARTIAL_REQUIRES_REVIEW')})
        self.assertEqual((result['verified'],result['review'],result['pending']),(0,1,0))

    def test_multiple_receipts_do_not_hide_a_partial_result(self):
        entries={'a':dict(code='920085.BJ',status='SYMBOL_PARTIAL_REQUIRES_REVIEW'),
                 'b':dict(code='920085.BJ',status='SYMBOL_VERIFIED')}
        self.assertEqual(summarize(['920085.BJ'],entries)['review'],1)

    def test_source_only_partial_can_be_recaptured_and_superseded(self):
        old=dict(code='920085.BJ',status='SYMBOL_PARTIAL_REQUIRES_REVIEW',production_writes=False,
                 periods=[dict(table=t,status='SOURCE_REVIEW_REQUIRED' if i==0 else 'VERIFIED')
                          for i,(t,_) in enumerate(PERIODS)])
        new=dict(code='920085.BJ',status='SYMBOL_VERIFIED')
        snapshots=Mock(side_effect=[{'old':old},{'old':old,'new':new}])
        worker=Mock(); worker.poll.return_value=None; leases=[]
        def write(_,value):
            leases.append(value); new['source_attempt']=value['run_id']
        result=run(self.index,self.manifest,snapshot=snapshots,start_worker=lambda _:worker,
                   write_lease=write,clear_lease=Mock(),
                   finish=lambda *args:args[-1],stopped=lambda:False,deadline=200,
                   clock=lambda:100,sleep=lambda _:None)
        self.assertEqual((result['verified'],result['review']),(1,0))
        self.assertEqual(leases[0]['fresh_symbols'],['920085.BJ'])
        worker.terminate.assert_called_once()

    def test_unknown_write_is_never_automatically_recaptured(self):
        old=dict(code='920085.BJ',status='SYMBOL_PARTIAL_REQUIRES_REVIEW',production_writes='UNKNOWN',
                 periods=[dict(table=t,status='SOURCE_REVIEW_REQUIRED' if i==0 else 'VERIFIED')
                          for i,(t,_) in enumerate(PERIODS)])
        worker=Mock()
        result=run(self.index,self.manifest,snapshot=lambda:{'old':old},start_worker=worker,
                   write_lease=Mock(),clear_lease=Mock(),finish=lambda *args:args[-1],
                   stopped=lambda:False,deadline=200,clock=lambda:100,sleep=lambda _:None)
        self.assertEqual(result['review'],1)
        worker.assert_not_called()

    def test_irrecoverable_historical_asof_is_reported_without_repeated_capture(self):
        old=dict(code='920085.BJ',status='SYMBOL_PARTIAL_REQUIRES_REVIEW',production_writes=False,
                 periods=[dict(table=t,status='SOURCE_REVIEW_REQUIRED' if i==0 else 'VERIFIED',
                               source_reason='RETROSPECTIVE_ASOF_UNAVAILABLE' if i==0 else None)
                          for i,(t,_) in enumerate(PERIODS)])
        worker=Mock()
        result=run(self.index,self.manifest,snapshot=lambda:{'old':old},start_worker=worker,
                   write_lease=Mock(),clear_lease=Mock(),finish=lambda *args:args[-1],
                   stopped=lambda:False,deadline=200,clock=lambda:100,sleep=lambda _:None)
        self.assertEqual(result['review'],1)
        worker.assert_not_called()

    def test_new_partial_cannot_clear_old_partial(self):
        old=dict(code='920085.BJ',status='SYMBOL_PARTIAL_REQUIRES_REVIEW',production_writes=False,
                 periods=[dict(table=t,status='SOURCE_REVIEW_REQUIRED' if i==0 else 'VERIFIED')
                          for i,(t,_) in enumerate(PERIODS)])
        new=dict(old)
        snapshots=Mock(side_effect=[{'old':old},{'old':old,'new':new}])
        worker=Mock(); worker.poll.return_value=None
        result=run(self.index,self.manifest,snapshot=snapshots,start_worker=lambda _:worker,
                   write_lease=lambda _,value:new.update(source_attempt=value['run_id']),
                   clear_lease=Mock(),finish=lambda *args:args[-1],
                   stopped=lambda:False,deadline=200,clock=lambda:100,sleep=lambda _:None)
        self.assertEqual((result['verified'],result['review']),(0,1))

    def test_unrelated_new_receipt_cannot_complete_a_fresh_attempt(self):
        old=dict(code='920085.BJ',status='SYMBOL_PARTIAL_REQUIRES_REVIEW',production_writes=False,
                 periods=[dict(table=t,status='SOURCE_REVIEW_REQUIRED' if i==0 else 'VERIFIED')
                          for i,(t,_) in enumerate(PERIODS)])
        entries={'old':old}; worker=Mock();worker.poll.return_value=None; count=[]
        def send(_,value):
            count.append(1)
            if len(count)==1:
                entries['other']=dict(code='920085.BJ',status='SYMBOL_VERIFIED',source_attempt='f'*32)
            else:
                entries['right']=dict(code='920085.BJ',status='SYMBOL_VERIFIED',source_attempt=value['run_id'])
        result=run(self.index,self.manifest,snapshot=lambda:dict(entries),start_worker=lambda _:worker,
                   write_lease=send,clear_lease=Mock(),finish=lambda *args:args[-1],
                   stopped=lambda:False,deadline=200,clock=lambda:100,sleep=lambda _:None)
        self.assertEqual(len(count),2)
        self.assertEqual(result['verified'],1)

    def test_evidenced_suspension_is_distinct_and_conflicting_receipt_still_reviewed(self):
        code='688798.SH'; day='2026-11-10'
        evidence=dict(code=code,trade_day=day,captured_at='2026-11-10T15:35:00+08:00',
                      time=1794294002000,openInt=1,volume=0,amount=0)
        periods=[dict(table=t,status='SUSPENDED_NO_BARS') for t in
                 ('min_k','min5_k','min15_k','min30_k','min60_k','hour2_k','day_k')]
        periods += [dict(table=t,status='VERIFIED') for t in
                    ('week_k','month_k','quarter_k','halfyear_k','year_k')]
        suspended=dict(code=code,status='SYMBOL_PARTIAL_REQUIRES_REVIEW',
                       suspension_evidence=evidence,periods=periods)
        result=summarize([code],{'a':suspended},day)
        self.assertEqual((result['verified'],result['suspended'],result['review']),(0,1,0))
        result=summarize([code],{'a':suspended,'b':dict(code=code,status='SYMBOL_VERIFIED')},day)
        self.assertEqual((result['verified'],result['suspended'],result['review']),(0,0,1))
        result=summarize([code],{'a':suspended},'2026-11-11')
        self.assertEqual(result['review'],1)


if __name__=='__main__':
    unittest.main()
