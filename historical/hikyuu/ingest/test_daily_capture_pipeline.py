from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch, Mock

from historical.hikyuu.ingest.daily_capture_pipeline import pipeline
from historical.hikyuu.ingest.daily_market_capture_queue import capture_and_deliver, deliver_staged, SourceDayRollover
from historical.hikyuu.ingest.daily_market_backpressure import DeliveryWindow
from historical.hikyuu.ingest.daily_market_bundle import sha
from historical.hikyuu.ingest.test_daily_ack_snapshot import receipt
from historical.hikyuu.ingest.test_daily_market_bundle import DailyMarketBundleTests


class PipelineTests(unittest.TestCase):
    def test_pipeline_excludes_long_disconnection_from_stall_time(self):
        now=[0]
        value=receipt()
        class Window:
            limit=2
            exclude_blocked_polls=True
            pending={}
            counts={}
            calls=0
            def add(self,code,digest): self.pending[digest]=code
            def poll(self):
                self.calls+=1
                if self.calls==1:
                    now[0]+=1800
                    return 0
                self.pending.clear()
                self.counts['ACK_VERIFIED']=1
                return 1
            def check_running(self): pass
        result=pipeline([value['code']],lambda _:dict(status='DELIVERED_NOT_PUBLISHED',
                        bundle_sha256=value['bundle_sha256']),Mock(),Window(),workers=1,
                        stopped=lambda:False,emit=lambda _:None,clock=lambda:now[0])
        self.assertEqual(result['ack_counts']['ACK_VERIFIED'],1)

    def test_previously_delivered_source_without_ack_is_uploaded_again(self):
        class Window:
            limit = 4
            pending = {}
            counts = {}
            def add(self, code, digest): self.pending[digest] = code
            def poll(self):
                count = len(self.pending)
                self.pending.clear()
                return count
            def check_running(self): pass
        digest = 'a' * 64
        upload = Mock(return_value=(dict(status='DELIVERED_NOT_PUBLISHED',bundle_sha256=digest,replay=True),{}))
        result = pipeline(['000001.SH'],lambda _:dict(status='DELIVERED_NOT_PUBLISHED',
                          bundle_sha256=digest,recheck_delivery=True),upload,Window(),workers=1,
                          stopped=lambda:False,emit=lambda _:None)
        upload.assert_called_once_with('000001.SH')
        self.assertEqual(result['counts']['replay'],1)

    def test_full_packed_pipeline_sql_receipts_batch_ack_and_restart_no_duplicate_writes(self):
        self._check_full_pipeline(False)

    def test_lost_upload_response_and_ack_connection_recover_without_duplicate_writes(self):
        self._check_full_pipeline(True)

    def test_lost_archive_and_ack_after_restart_do_not_duplicate_writes(self):
        self._check_full_pipeline(False, simulate_server_loss=True)

    def _check_full_pipeline(self, inject_connection_failures, simulate_server_loss=False):
        from contextlib import nullcontext
        from historical.hikyuu.ingest.daily_capture_pipeline import run_pipelined
        from historical.hikyuu.ingest.daily_ack_snapshot import SnapshotPublisher
        from historical.hikyuu.ingest.daily_packed_delivery import materialize
        from historical.hikyuu.ingest.daily_market_server import process_delivery
        from historical.hikyuu.ingest.run_daily_market_worker import notice
        from historical.hikyuu.ingest.run_terminal_minute_worker import atomic_notice
        from historical.hikyuu.ingest.test_daily_market_process_symbol import FakeDB
        from historical.hikyuu.ingest.test_daily_market_run_plan import DailyRunPlanTests
        from historical.hikyuu.ingest.daily_market_run_plan import build_plan
        from historical.hikyuu.ingest.daily_market_calendar import capture_calendar
        from historical.hikyuu.ingest.test_daily_packed_delivery import LocalSFTP
        at=datetime(2026,11,4,16,tzinfo=timezone(timedelta(hours=8)))
        plan=build_plan(DailyRunPlanTests().catalog(),'2026-11-04')
        calendar_api=Mock()
        calendar_api.get_trading_calendar.return_value=['20261104']
        calendar_api.get_trading_dates.return_value=[int(at.replace(hour=0).timestamp()*1000)]
        calendar=capture_calendar(calendar_api,'2026-11-04',at)
        report,raw=DailyMarketBundleTests().capture()
        db=FakeDB()
        server_lock=threading.Lock()
        connections=[]
        ack_failed=[]
        producer=threading.get_ident()
        capture_calls=[]
        def capture(api,code,*args):
            self.assertEqual(threading.get_ident(),producer)
            capture_calls.append(code)
            return dict(report,code=code,captured_at=(at+timedelta(seconds=len(capture_calls))).isoformat()),dict(raw)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp).resolve()
            control=root/('a'*64)
            control.mkdir()
            incoming=root/'remote'/'hikyuu_terminal_samples'
            incoming.mkdir(parents=True)
            acks=root/'remote'/'hikyuu_terminal_daily_results'
            publisher=SnapshotPublisher(acks,'a'*64,'2026-11-04')
            class Client(LocalSFTP):
                def __init__(self):
                    super().__init__()
                    self.owner=threading.get_ident()
                    self.closed=False
                def open(self,*args):
                    if threading.get_ident()!=self.owner: raise AssertionError('Shared SFTP connection')
                    if inject_connection_failures and str(args[0]).endswith('ack-snapshot.json.gz') and not ack_failed:
                        ack_failed.append(True)
                        raise ConnectionResetError('lost ACK connection')
                    return super().open(*args)
                def get_channel(self): return Mock()
                def close(self): self.closed=True
                def rename(self,source,target):
                    super().rename(source,target)
                    with server_lock:
                        folder=materialize(Path(target),incoming,plan)
                        digest=Path(target).name[7:-4]
                        result=process_delivery(db,plan,calendar,folder,digest,root/'server',
                                                lock_factory=lambda table:nullcontext())
                        ack=notice(result,'a'*64,digest)
                        atomic_notice(acks,digest,ack)
                        publisher.add(digest,ack)
                        publisher.flush()
                    if inject_connection_failures:
                        raise ConnectionResetError('archive published, response lost')
            def connect():
                client=Client()
                connections.append(client)
                return Mock(),client
            kwargs=dict(api=Mock(),plan=plan,calendar=calendar,symbols=['000001.SH','510300.SH'],
                at=lambda:at,control=control,shared=lambda code:nullcontext(),check_history=lambda:None,
                sftp=Client(),run_root=(root/'remote').as_posix(),remote_root=(root/'remote'/'qmt_kline').as_posix(),
                connector=connect,workers=2,limit=4,require_same_day=True,emit=lambda _:None)
            with patch('historical.hikyuu.ingest.daily_market_capture_queue.collect_candidate',side_effect=capture) as source:
                first=run_pipelined(**kwargs)
                self.assertEqual(first['ack_counts']['ACK_VERIFIED'],2)
                self.assertEqual(len(db.requests),24)
                if simulate_server_loss:
                    digest=next(key for key,value in publisher.entries.items() if value['code']=='000001.SH')
                    (acks/(digest+'.json')).unlink()
                    (incoming/('packed_'+digest+'.zip')).unlink()
                    publisher=SnapshotPublisher(acks,'a'*64,'2026-11-04')
                second=run_pipelined(**kwargs)
                self.assertEqual(second['counts']['replay'],2)
                self.assertEqual(len(db.requests),24)
                self.assertEqual(source.call_count,2)
                third=run_pipelined(**dict(kwargs,source_root=control/'sources'/'retry_test',source_attempt='d'*32))
                self.assertEqual(third['ack_counts']['ACK_VERIFIED'],2)
                self.assertEqual(len(db.requests),24)
                self.assertEqual(source.call_count,4)
                self.assertTrue((control/'sources'/'retry_test').is_dir())
                self.assertEqual(sum(item.get('source_attempt')=='d'*32 for item in publisher.entries.values()),2)
            self.assertTrue(all(c.closed for c in connections))
            for rows in db.tables.values():
                self.assertEqual(len(rows),len({(r['market'],r['code'],r['date']) for r in rows}))

    def test_capture_and_upload_overlap_distinct_workers_and_bounded_capacity(self):
        values,threads,events={},set(),[]
        guard=threading.Lock()
        first_upload=threading.Event()
        second_capture=threading.Event()
        producer=threading.get_ident()
        window=DeliveryWindow('a'*64,'2026-11-05',4,values.get,lambda:None,events.append)
        symbols=[receipt(i)['code'] for i in range(1,13)]
        def prepare(code):
            self.assertEqual(threading.get_ident(),producer)
            self.assertLessEqual(len(window.pending),4)
            if code==symbols[1]:
                self.assertTrue(first_upload.wait(2))
                second_capture.set()
            return dict(status='STAGED')
        def upload(code):
            with guard: threads.add(threading.get_ident())
            if code==symbols[0]:
                first_upload.set()
                self.assertTrue(second_capture.wait(2))
            time.sleep(.01)
            item=receipt(int(code[:6]))
            values[item['bundle_sha256']]=item
            return dict(status='DELIVERED_NOT_PUBLISHED',bundle_sha256=item['bundle_sha256']),{}
        result=pipeline(symbols,prepare,upload,window,workers=2,stopped=lambda:False,emit=events.append)
        self.assertEqual(result['counts']['fresh'],12)
        self.assertEqual(result['ack_counts']['ACK_VERIFIED'],12)
        self.assertEqual(result['ack_pending'],0)
        self.assertGreater(len(threads),1)
        self.assertNotIn(producer,threads)

    def test_stop_drains_uploads_without_starting_more_capture(self):
        stop=threading.Event()
        uploaded=[]
        prepared=[]
        window=DeliveryWindow('a'*64,'2026-11-05',4,lambda _:None,lambda:None,lambda _:None)
        def prepare(code):
            prepared.append(code)
            stop.set()
            return dict(status='STAGED')
        def upload(code):
            time.sleep(.01)
            uploaded.append(code)
            return dict(status='DELIVERED_NOT_PUBLISHED',bundle_sha256='1'*64),{}
        result=pipeline(['000001.SZ','000002.SZ'],prepare,upload,window,workers=2,
                        stopped=stop.is_set,emit=lambda _:None)
        self.assertEqual(prepared,['000001.SZ'])
        self.assertEqual(uploaded,prepared)
        self.assertEqual(result['status'],'DAILY_CAPTURE_STOPPED')
        self.assertEqual(result['ack_pending'],1)

    def test_replay_does_not_upload_and_upload_error_never_becomes_ack(self):
        value=receipt()
        window=DeliveryWindow('a'*64,'2026-11-05',2,lambda digest:value if digest==value['bundle_sha256'] else None,
                              lambda:None,lambda _:None)
        def prepare(code):
            return dict(status='DELIVERED_NOT_PUBLISHED',bundle_sha256=value['bundle_sha256']) if code==value['code'] else dict(status='STAGED')
        upload=Mock(side_effect=ConnectionError('unknown upload outcome'))
        result=pipeline([value['code'],'000002.SZ'],prepare,upload,window,workers=1,
                        stopped=lambda:False,emit=lambda _:None)
        self.assertEqual(upload.call_count,1)
        self.assertEqual(result['counts']['replay'],1)
        self.assertEqual(result['counts']['UPLOAD_REQUIRES_REVIEW'],1)
        self.assertEqual(result['ack_counts']['ACK_VERIFIED'],1)

    def test_duplicate_symbol_and_day_rollover(self):
        window=DeliveryWindow('a'*64,'2026-11-05',2,lambda _:None,lambda:None,lambda _:None)
        prepare=Mock(side_effect=SourceDayRollover())
        with self.assertRaises(ValueError):
            pipeline(['000001.SZ']*2,prepare,Mock(),window,workers=1,stopped=lambda:False,emit=lambda _:None)
        upload=Mock()
        result=pipeline(['000001.SZ'],prepare,upload,window,workers=1,stopped=lambda:False,emit=lambda _:None)
        self.assertEqual(result['status'],'DAILY_CAPTURE_STOPPED')
        upload.assert_not_called()

    def test_stage_then_uncertain_upload_recovers_same_bytes_without_capture_or_lock(self):
        report,raw=DailyMarketBundleTests().capture()
        at=datetime(2026,11,4,16,tzinfo=timezone(timedelta(hours=8)))
        locks=[]
        @contextmanager
        def lock(code):
            locks.append('enter')
            try: yield
            finally: locks.append('exit')
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            with patch('historical.hikyuu.ingest.daily_market_capture_queue.collect_candidate',return_value=(report,raw)) as capture:
                state=capture_and_deliver(None,'000001.SH','2026-11-04',at,tmp,lock_factory=lock,
                                          deliver=None,stage_only=True)
                self.assertEqual(state['status'],'STAGED')
                self.assertEqual(locks,['enter','exit'])
                with self.assertRaises(ConnectionError):
                    deliver_staged('000001.SH','2026-11-04',tmp,Mock(side_effect=ConnectionError()))
                result=deliver_staged('000001.SH','2026-11-04',tmp,lambda files:sha(files['bundle.json']))
                self.assertEqual(result['bundle_sha256'],state['bundle_sha256'])
                send=Mock()
                replay=deliver_staged('000001.SH','2026-11-04',tmp,send)
                send.assert_not_called()
                self.assertTrue(replay['replay'])
                capture.assert_called_once()
            self.assertEqual(locks,['enter','exit'])


if __name__=='__main__': unittest.main()
