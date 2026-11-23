"""Offline tests only: no production connections or SDK."""
import base64
import gzip
from datetime import datetime, timezone, timedelta
import hashlib
import json
import os
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import zlib
from scripts.verify.monitor_acceptance_window import (
    Sink, Observer, BudgetStop, bounded_window_end, gates, main,
    validate_profile, ROOT, MAX_FRAME,
)

class Tests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.path=Path(self.tmp.name)
    def tearDown(self): self.tmp.cleanup()
    def sink(self,**kw):
        return Sink(self.path,disk=lambda _:SimpleNamespace(free=100*1024**3),**kw)
    def test_wire_offsets_hash(self):
        sink=self.sink()
        for wire in (b'\x00\xffabc','中文'):
            shard,offset=sink.frame('/ws/raw',wire,123,456)
            sink.flush()
            with gzip.open(self.path/f'capture-{shard:04d}.jsonl.gz','rb') as f:
                f.seek(offset); row=json.loads(f.readline())
            original=wire if isinstance(wire,bytes) else wire.encode()
            self.assertEqual(base64.b64decode(row['frame_b64']),original)
            self.assertEqual(row['sha256'],hashlib.sha256(original).hexdigest())
            self.assertEqual(row['byte_offset'],offset)
            self.assertEqual(row['capture_shard'],shard)
        sink.finish_shard()
        manifest=json.loads((self.path/'manifest.jsonl').read_text())
        capture=self.path/'capture-0001.jsonl.gz'
        self.assertEqual(manifest['compression'],'gzip')
        self.assertEqual(manifest['sha256'],hashlib.sha256(capture.read_bytes()).hexdigest())
    def test_shard_byte_budget(self):
        sink=self.sink(shard_limit=800)
        for _ in range(4): sink.frame('/ws/raw',b'a'*80,1,2)
        sink.finish_shard()
        self.assertGreater(sink.shard,1)
        self.assertTrue(all(p.stat().st_size<=800 for p in self.path.glob('capture-*')))

    def test_lossless_stream_compression_is_budgeted_on_persisted_bytes(self):
        sink=self.sink()
        for _ in range(100): sink.frame('/ws/raw',b'a'*1024,1,2)
        sink.finish_shard()
        capture=self.path/'capture-0001.jsonl.gz'
        rows=[json.loads(line) for line in gzip.open(capture,'rb')]
        self.assertEqual(len(rows),100)
        self.assertTrue(all(base64.b64decode(row['frame_b64'])==b'a'*1024 for row in rows))
        self.assertEqual(sink.total,capture.stat().st_size)
        self.assertLess(sink.total,30_000)

    def test_compression_sync_flush_is_batched_without_losing_visibility(self):
        sink=self.sink(flush_bytes=10*1024**2,flush_seconds=3600)
        for _ in range(100): sink.frame('/ws/raw',b'a'*1024,1,2)
        self.assertEqual(sink.metrics['flushes'],0)
        self.assertGreater(sink.state()['pending_logical_bytes'],0)
        sink.flush()
        self.assertEqual(sink.metrics['flushes'],1)
        partial=(self.path/'capture-0001.jsonl.gz').read_bytes()
        decoder=zlib.decompressobj(31)
        self.assertEqual(len(decoder.decompress(partial).splitlines()),100)
        sink.finish_shard()
        self.assertEqual(len(list(gzip.open(self.path/'capture-0001.jsonl.gz','rb'))),100)

    def test_buffered_compression_cannot_bypass_session_budget(self):
        sink=self.sink(limit=1024**2+2200,flush_bytes=10*1024**2,flush_seconds=3600)
        accepted=0
        with self.assertRaises(BudgetStop):
            while True:
                sink.frame('/ws/raw',os.urandom(400),1,2); accepted+=1
        self.assertGreater(accepted,0)
        self.assertEqual(sink.frames,accepted)
        self.assertEqual(sink.lost,1)
        sink.finish_shard()
    def test_time_rotation(self):
        now=[1]; sink=self.sink(clock=lambda:now[0]); sink.write('event')
        now[0]=302; sink.rotate_idle(); self.assertIsNone(sink.handle)
        sink.write('event'); sink.finish_shard(); self.assertEqual(sink.shard,2)
    def test_session_budget_stops(self):
        sink=self.sink(limit=1024**2+10)
        with self.assertRaises(BudgetStop): sink.frame('route',b'abc',1,2)
        self.assertEqual(sink.lost,1); self.assertEqual(sink.frames,0)
    def test_disk_reserve(self):
        sink=Sink(self.path,disk=lambda _:SimpleNamespace(free=1))
        with self.assertRaises(BudgetStop): sink.write('event')
        self.assertEqual(sink.total,0)
    def test_oversize(self):
        sink=self.sink()
        with self.assertRaises(BudgetStop): sink.frame('route',b'x'*(MAX_FRAME+1),1,2)
        self.assertEqual(sink.lost,1)
    def test_end_stop_file(self):
        obs=Observer(self.sink(),time.time()-1,self.path/'STOP')
        self.assertFalse(obs.active())
        obs=Observer(self.sink(),time.time()+30,self.path/'STOP')
        self.assertTrue(obs.active()); (self.path/'STOP').touch(); self.assertFalse(obs.active())
    def test_retries_bounded(self):
        sink=self.sink(); obs=Observer(sink,time.time()+120,self.path/'STOP')
        with patch.object(obs,'connection',side_effect=ValueError),patch.object(obs,'wait') as wait:
            obs.worker('/ws/raw','control.subscribed')
        self.assertEqual([x.args[0] for x in wait.call_args_list],[10,20,30])
        self.assertEqual(obs.reason,'reconnect_budget_exhausted')
        self.assertEqual(sink.counts['coverage_gap'],4); sink.finish_shard()
    def test_dry_run_no_network(self):
        with patch('scripts.verify.monitor_acceptance_window.snapshot',side_effect=AssertionError):
            self.assertEqual(main(['--date','2026-10-14','--output',str(self.path/'run'),
                                  '--helper','unused','--lock','unused']),0)

    def test_morning_profile_allows_only_bounded_preflight_lead(self):
        profile=self.path/'morning.json'
        profile.write_text(json.dumps({
            'schema':'acceptance_g00.v1','trade_date':'2026-10-16','plan':'morning',
            'approval_reference':'user-authorized-long-acceptance','timezone':'Asia/Shanghai',
            'symbol':'601318.SH','start':'2026-10-16T09:15:00+08:00',
            'end':'2026-10-16T11:30:00+08:00','limits':{
                'max_connections':4,'max_bytes':4*1024**3,
                'min_free_bytes':5*1024**3,'max_wall_seconds':8100,
            },'forecast_persisted_bytes_per_second':200000,
            'forecast_evidence':'prior bounded production capture',
        }))
        preflight=datetime.fromisoformat('2026-10-16T08:45:00+08:00').timestamp()
        self.assertEqual(validate_profile(profile,'2026-10-16','morning',now=preflight)['plan'],'morning')
        with self.assertRaisesRegex(BudgetStop,'outside_approved_window'):
            validate_profile(profile,'2026-10-16','morning',now=preflight-1)

    def test_preflight_does_not_shorten_approved_market_window(self):
        start=datetime.fromisoformat('2026-10-16T09:15:00+08:00').timestamp()
        approved_end=datetime.fromisoformat('2026-10-16T11:30:00+08:00').timestamp()
        self.assertEqual(bounded_window_end(start,approved_end,8100),approved_end)
        self.assertEqual(bounded_window_end(start,approved_end,60),start+60)
    def test_calendar_and_protected_gates(self):
        now=datetime.fromisoformat('2026-10-16T10:00:00+08:00')
        day=now.date().isoformat()
        calendar=json.loads((ROOT/'deploy/realtime/calendar/cn_a_2026.json').read_text(encoding='utf-8'))
        from scripts.verify.acceptance_snapshot import RESIDENTS, PROTECTED
        states={name:{'ActiveState':'active','MainPID':str(i+1)} for i,name in enumerate(RESIDENTS)}
        value=dict(server_time=now.isoformat(),calendar=calendar,pressure_policy='disabled-production',
                   monitor_timer='active',held_deploy_locks=[],states=states,protected=list(PROTECTED),boot_id='mock-boot',formal=dict(
                   observed_at_utc=now.isoformat(),observed={'active_subscriptions':32},checks=dict.fromkeys(('slice_memory_bounded',
                   'qmt_datacenter_memory_bounded','wal_disk_free','no_callback_overflow',
                   'no_live_publish_drop','source_subscribed'),True)))
        with patch('scripts.verify.monitor_acceptance_window.time.time',return_value=now.timestamp()):
            gates(value,day)
        value['formal']['observed_at_utc']=(now-timedelta(seconds=240)).isoformat()
        with patch('scripts.verify.monitor_acceptance_window.time.time',return_value=now.timestamp()):
            gates(value,day)
        value['formal']['observed_at_utc']=(now-timedelta(seconds=400)).isoformat()
        with patch('scripts.verify.monitor_acceptance_window.time.time',return_value=now.timestamp()),self.assertRaises(BudgetStop):
            gates(value,day)
        value['formal']['observed_at_utc']=now.isoformat()
        baseline=json.loads(json.dumps(value)); value['states'][PROTECTED[0]]['MainPID']='999'
        with patch('scripts.verify.monitor_acceptance_window.time.time',return_value=now.timestamp()),self.assertRaises(BudgetStop):
            gates(value,day,baseline)
        value['held_deploy_locks']=[{'pid':1}]
        with patch('scripts.verify.monitor_acceptance_window.time.time',return_value=now.timestamp()),self.assertRaises(BudgetStop):
            gates(value,day)
    def test_classification_failure_preserves_wire(self):
        class WS:
            def __enter__(self): return self
            def __exit__(self,*args): pass
            def send(self,value): pass
            def recv(self,**kw):
                if not getattr(self,'sent',False): self.sent=True; return 'not-json'
                obs.stop.set(); raise TimeoutError
        sink=self.sink(); obs=Observer(sink,time.time()+5,self.path/'STOP',connector=lambda *a,**kw:WS())
        obs.connection('/ws/raw','control.subscribed')
        self.assertEqual(sink.frames,1); self.assertEqual(obs.errors['/ws/raw'],1); sink.finish_shard()

    def test_pressure_control_stops_immediately_without_retry(self):
        for reason in ('consumer_queue_full', 'output_rate_quota_exceeded'):
            with self.subTest(reason=reason), tempfile.TemporaryDirectory() as folder:
                sink=Sink(Path(folder),disk=lambda _:SimpleNamespace(free=100*1024**3))
                control=json.dumps({'event_type':'control.resync_required','payload':{'reason':reason}})
                class WS:
                    def __enter__(self): return self
                    def __exit__(self,*args): pass
                    def send(self,value): pass
                    def recv(self,**kw):
                        if not getattr(self,'sent',False): self.sent=True; return control
                        raise RuntimeError('must not read after pressure control')
                connector=unittest.mock.Mock(side_effect=lambda *a,**kw:WS())
                obs=Observer(sink,time.time()+5,Path(folder)/'STOP',connector=connector)
                with patch.object(obs,'wait') as wait:
                    obs.worker('/ws/raw','control.subscribed')
                self.assertTrue(obs.stop.is_set())
                self.assertEqual(obs.reason,'server_pressure_'+reason)
                self.assertEqual(connector.call_count,1)
                wait.assert_not_called()
                self.assertEqual(sink.frames,1)
                sink.finish_shard()

    def test_frame_received_during_stop_is_preserved(self):
        sink=self.sink()
        class WS:
            def __enter__(self): return self
            def __exit__(self,*args): pass
            def send(self,value): pass
            def recv(self,**kw):
                obs.halt('operator_stop_file')
                return json.dumps({'event_type':'control.subscribed','stream':'raw'})
        obs=Observer(sink,time.time()+5,self.path/'STOP',connector=lambda *a,**kw:WS())
        obs.connection('/ws/raw','control.subscribed')
        self.assertEqual(sink.frames,1)
        self.assertEqual(sink.lost,0)
        sink.finish_shard()

    def test_first_stop_reason_is_not_overwritten(self):
        obs=Observer(self.sink(),time.time()+5,self.path/'STOP')
        obs.halt('server_pressure_consumer_queue_full')
        obs.halt('operator_stop_file')
        self.assertEqual(obs.reason,'server_pressure_consumer_queue_full')

if __name__=='__main__': unittest.main()
