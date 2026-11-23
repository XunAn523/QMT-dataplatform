from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import queue
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from historical.hikyuu.ingest import prepare_older_market_quarter_plan as prepare
from historical.hikyuu.ingest import run_older_market_backfill as runner
from historical.hikyuu.ingest import older_backfill_priority as priority
from historical.hikyuu.ingest.market_minute_contract import expected_quarters, expected_older_quarters, load_quarter_plan
from historical.hikyuu.ingest.older_backfill_priority import quiet_hours, wait_for_daily, hold_proof_until_safe
from historical.hikyuu.ingest.terminal_minute_chunk import convert_chunk
from historical.hikyuu.ingest.run_terminal_market_backfill import marker_for, validate_legacy_scope
from historical.hikyuu.ingest.run_market_minute_worker import validate_done, validate_chunk
from historical.hikyuu.ingest.collect_terminal_minute_chunk import process
from historical.hikyuu.ingest.terminal_minute_chunk_bundle import bundle_files
from historical.hikyuu.ingest.audit_prior_2022_quarters import audit as audit_2022
from historical.hikyuu.ingest.run_terminal_holdings_backfill import save_state
from historical.hikyuu.ingest.terminal_minute_schedule import task_id
from historical.hikyuu.ingest import run_terminal_minute_worker as minute_worker
from historical.hikyuu.ingest import publish_terminal_minute_chunk as publisher


class OlderBackfillTests(unittest.TestCase):
    def test_2022_audit_keeps_empty_and_missing_distinct_from_verified(self):
        code='600519.SH'
        quarters=[item for item in expected_quarters() if item['start'].startswith('2022')]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp)
            for window,status in zip(quarters,['ACK_VERIFIED','EMPTY_UNRESOLVED']):
                save_state(root/'tasks'/(task_id(code,window)+'.json'),dict(code=code,**window,status=status))
            result=audit_2022(root,[[code]])
        self.assertEqual(result['task_counts'],dict(ACK_VERIFIED=1,EMPTY_UNRESOLVED=1,MISSING_TASK_RECORD=2))
        self.assertEqual(result['securities_with_unresolved_records'],1)
        self.assertFalse(result['coverage_verified'])

    def test_freeze_reuses_reviewed_universe_and_pins_eight_quarters(self):
        policies = dict(index_volume='SOURCE_UNCHANGED', terminal_cache='DELETE_ONLY_AFTER_FULL_FILE_ACK',
            beijing_pre_exchange_history='DO_NOT_MERGE_PRE_LISTING_HISTORY',
            existing_keys='PRESERVE_IDENTICAL_OR_REVIEW_CONFLICT', empty_source='RECORD_UNRESOLVED',
            conversion_loss='RECORD_FOR_REVIEW')
        securities = [dict(symbol=f'{i:06d}.SH', category='stock', type=1, valid=1) for i in range(8250)]
        prior = dict(schema='terminal-market-quarter-plan-v1',status='QUARTER_PLAN_PREPARED_NOT_STARTED',
                     production_writes=False,market_data_downloaded=False,period='1m',adjustment='none',
                     fill_data=False,volume_policy='SOURCE_UNCHANGED',window_policy='MARKET_QUARTER_92_V1',
                     cache_group_size=2,parent_plan_sha256='a'*64,terminal_metadata_sha256='b'*64,
                     securities=securities,windows=expected_quarters(),provisional_tasks=8250*9,policies=policies)
        raw = prepare.canonical(prior)
        previous_sha = hashlib.sha256(raw).hexdigest()
        with patch.object(prepare,'PREVIOUS_SHA',previous_sha): result = prepare.derive(raw)
        self.assertEqual(result['securities'],prior['securities'])
        self.assertEqual(result['source_quarter_plan_sha256'],previous_sha)
        self.assertEqual(result['windows'],expected_older_quarters())
        self.assertEqual((result['windows'][0],result['windows'][-1]),
                         (dict(start='20211001',end='20211231'),dict(start='20200101',end='20200331')))
        self.assertEqual(result['provisional_tasks'],8250*8)
        self.assertEqual(prior['windows'],expected_quarters())
        payload=prepare.canonical(result)
        self.assertEqual(load_quarter_plan(payload,hashlib.sha256(payload).hexdigest())['volume_policy'],'SOURCE_UNCHANGED')
        result['windows'][0]['end']='20220101'
        payload=prepare.canonical(result)
        with self.assertRaises(ValueError): load_quarter_plan(payload,hashlib.sha256(payload).hexdigest())

    def test_older_source_reaches_receiver_unchanged_and_out_of_scope_is_rejected(self):
        api, frame=Mock(), Mock()
        frame.columns=['time','open','high','low','close','volume','amount']
        frame.to_csv.return_value=('source_index,time,open,high,low,close,volume,amount\n'
                                   '20211230093000,1640827800000,12.17,12.44,12.03,12.14,123,121700\n')
        api.get_local_data.return_value={'000001.SH':frame}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp)
            report=process(api,'000001.SH','20211001','20211231',root,market_quarter=True)
            (root/'manifest.json').write_text(json.dumps(report))
            files=bundle_files(root/'manifest.json')
            folder=root/'received'; folder.mkdir()
            for name,data in files.items(): (folder/name).write_bytes(data)
            sha=hashlib.sha256(files['bundle.json']).hexdigest()
            _,rows=validate_chunk(folder,sha,{'000001.SH'},expected_older_quarters(),{})
            self.assertEqual(rows[0]['volume'],123000)
            stored=[]
            db=Mock()
            db.request.side_effect=lambda sql,**kw:stored.extend(
                json.loads(line) for line in sql.split('FORMAT JSONEachRow\n')[1].splitlines())
            snapshot=lambda db,bundle:dict(table={'uuid':'t'},columns=['c'],rows=list(stored))
            first=dict(status='FIRST_TERMINAL_MINUTE_PUBLISHED_VERIFIED',production_writes=True,client_readback=True)
            fcntl=Mock(LOCK_EX=1,LOCK_NB=2)
            def link(source,target): Path(target).write_bytes(Path(source).read_bytes())
            with patch.dict(sys.modules,{'fcntl':fcntl}), patch.object(minute_worker,'BASE',root), \
                 patch.object(publisher,'target_snapshot',side_effect=snapshot), \
                 patch.object(publisher,'durable_json',side_effect=lambda path,value:path.write_text(json.dumps(value))), \
                 patch.object(minute_worker.os,'link',side_effect=link):
                self.assertEqual(minute_worker.process_one(db,folder,sha,{'000001.SH'},first,
                    ack_root=root/'acks',notices=root/'notices',control_root=root/'controls'),'ACK_VERIFIED')
                self.assertEqual(minute_worker.process_one(db,folder,sha,{'000001.SH'},first,
                    ack_root=root/'acks',notices=root/'notices',control_root=root/'controls'),'ALREADY_ACKED')
            self.assertEqual(stored[0]['volume'],123000)
            db.request.assert_called_once()
        with self.assertRaises(ValueError): convert_chunk('000001.SH','20191001','20191231',[],market_quarter=True)
        with self.assertRaises(ValueError): convert_chunk('000001.SH','20211001','20220101',[],market_quarter=True)

    def test_batch_completion_checks_correct_eight_window_count(self):
        sha='a'*64; symbols=['000001.SH','600519.SH']
        counts=dict(ACK_VERIFIED=10,EMPTY_UNRESOLVED=2,REVIEW_REQUIRED=1,PRE_LISTING_EXCLUDED=3)
        marker=marker_for(sha,0,symbols,counts,window_count=8)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            path=Path(tmp)/'done.json'; path.write_text(json.dumps(marker))
            self.assertTrue(validate_done(path,sha,0,symbols,8))
            with self.assertRaises(ValueError): validate_done(path,sha,0,symbols,9)

    def test_legacy_producer_cannot_run_the_older_plan_without_daily_coordination(self):
        validate_legacy_scope(dict(windows=expected_quarters()))
        with self.assertRaisesRegex(ValueError,'daily-coordinated'):
            validate_legacy_scope(dict(windows=expected_older_quarters()))

    def test_priority_window_and_active_daily_block_new_quarters(self):
        for text,expected in [('14:44',False),('14:45',True),('17:59',True),('18:00',False),('18:29',False)]:
            self.assertEqual(quiet_hours(datetime.strptime(text,'%H:%M')),expected)
        moments=iter([datetime(2026,11,6,15),datetime(2026,11,6,18,0),datetime(2026,11,6,18,1)])
        busy=Mock(side_effect=[True,False]); sleep=Mock()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            wait_for_daily(Path(tmp)/'STOP',now=lambda:next(moments),busy=busy,sleep=sleep,emit=lambda _:None)
        self.assertEqual(sleep.call_count,2)
        self.assertEqual(busy.call_count,2)

    def test_stop_during_priority_wait_never_starts_a_quarter(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            stop=Path(tmp)/'STOP'; stop.touch()
            busy=Mock()
            with self.assertRaisesRegex(RuntimeError,'STOP'):
                wait_for_daily(stop,now=lambda:datetime(2026,11,6,15),busy=busy,sleep=Mock())
            busy.assert_not_called()

    def test_proof_stays_active_through_daily_execution(self):
        moments=iter([datetime(2026,11,6,15),datetime(2026,11,7,0,6),datetime(2026,11,7,0,7)])
        busy=Mock(side_effect=[True,False]); sleep=Mock()
        hold_proof_until_safe(now=lambda:next(moments),busy=busy,sleep=sleep,emit=lambda _:None)
        self.assertEqual(sleep.call_count,2)

    def test_each_window_yields_before_using_the_shared_security_lock(self):
        from historical.qmt_kline import delivery
        windows=expected_older_quarters()[:2]
        events=[]
        connector=Mock()
        def job(plan, root, terminal, symbol, group):
            events.append(group[0]['start'])
            if group == [windows[1]]: self.assertEqual(plan['prior_cache_deferred_anchor'],'prior.json')
            return dict(status='RUN_FINISHED_WITH_UNRESOLVED', counts={'ACK_VERIFIED':1},
                        cache_cleanup_counts={'DEFERRED':1},cache_deferred_anchor='prior.json')
        with patch.object(priority,'wait_for_daily',side_effect=lambda path:events.append('wait')), \
             patch.object(priority,'symbol_job',side_effect=job), \
             patch.object(delivery,'windows_daily_sftp_cli',connector,create=True), \
             patch.dict(sys.modules, {'historical.qmt_kline.delivery.windows_daily_sftp_cli':connector}):
            actual=runner.older_symbol_job({},'root','terminal','600519.SH',windows)
        self.assertEqual(events,['wait','20211001','wait','20210701'])
        self.assertEqual(actual['counts']['ACK_VERIFIED'],2)

    def test_low_disk_stops_before_canary_download(self):
        window=expected_older_quarters()[0]
        candidates=[('600519.SH',[window]),('000001.SH',[window])]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp, \
             patch.object(runner,'jobs_for_canary',return_value=candidates), \
             patch.object(runner,'wait_for_daily'), \
             patch.object(runner.shutil,'disk_usage',return_value=Mock(free=0)), \
             patch.object(runner,'process') as capture:
            with self.assertRaisesRegex(RuntimeError,'disk reserve'):
                runner.canary_then_run({},Path(tmp),Path(tmp),Mock())
            capture.assert_not_called()

    @unittest.skipUnless(os.name=='posix','Linux ClickHouse writer flock integration')
    def test_history_publisher_waits_for_the_same_minute_writer_lock_as_daily(self):
        from historical.hikyuu.ingest.daily_market_coordination import writer_lock
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp)
            db=Mock()
            with patch.object(minute_worker,'BASE',root), \
                 patch.object(minute_worker,'load_chunk',return_value=(
                     dict(code='600519.SH',start='20211001',end='20211231'),{},[{'date':1}])), \
                 patch.object(minute_worker,'publish',side_effect=RuntimeError('publisher reached')) as publish:
                with writer_lock('min_k',root/'daily.lock',root/'minute-production-writer.lock'):
                    result=minute_worker.process_one(db,root/'bundle','a'*64,{'600519.SH'}, {},
                        ack_root=root/'ack',notices=root/'notices',control_root=root/'control')
                self.assertEqual(result,'LOCK_BUSY')
                publish.assert_not_called()
                with self.assertRaisesRegex(RuntimeError,'publisher reached'):
                    minute_worker.process_one(db,root/'bundle','a'*64,{'600519.SH'}, {},
                        ack_root=root/'ack',notices=root/'notices',control_root=root/'control')
                publish.assert_called_once()
                db.request.assert_not_called()

    @unittest.skipUnless(os.name=='nt','Windows cross-process byte-range locks and junction')
    def test_daily_and_new_history_share_real_security_and_runner_locks(self):
        from historical.hikyuu.ingest.history_worker_attestation import history_guard
        from historical.hikyuu.ingest.terminal_symbol_coordination import symbol_lock
        code='''
import msvcrt,sys
from pathlib import Path
from historical.hikyuu.ingest.history_worker_attestation import create_proof
from historical.hikyuu.ingest.terminal_symbol_coordination import symbol_lock
root,new,src=map(Path,sys.argv[1:])
with (root/'runner.lock').open('r+b') as f:
 msvcrt.locking(f.fileno(),msvcrt.LK_NBLCK,1)
 create_proof(root,'a'*64,src)
 with symbol_lock(new,'600519.SH'):
  print('READY',flush=True)
  sys.stdin.readline()
 f.seek(0); msvcrt.locking(f.fileno(),msvcrt.LK_UNLCK,1)
'''
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp).resolve(); shared=root/'shared'; new=root/'new'
            shared.mkdir(); new.mkdir(); (shared/'symbol_locks').mkdir()
            (shared/'runner.lock').write_bytes(b'0')
            proc=subprocess.run(['cmd.exe','/c','mklink','/J',str(new/'symbol_locks'),str(shared/'symbol_locks')],
                                capture_output=True,text=True,errors='replace',creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
            self.assertEqual(proc.returncode,0)
            self.assertTrue(os.path.samefile(new/'symbol_locks',shared/'symbol_locks'))
            source=Path(__file__).resolve().parent
            child=subprocess.Popen([sys.executable,'-u','-c',code,str(shared),str(new),str(source)],
                                   stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            try:
                messages=queue.Queue()
                threading.Thread(target=lambda:messages.put(child.stdout.readline()),daemon=True).start()
                self.assertEqual(messages.get(timeout=15).strip(),'READY')
                with history_guard(shared,'a'*64,source) as mode: self.assertEqual(mode,'ACTIVE_COOPERATIVE')
                acquired=threading.Event()
                def daily():
                    with symbol_lock(shared,'600519.SH',poll_seconds=.03): acquired.set()
                thread=threading.Thread(target=daily,daemon=True); thread.start()
                self.assertFalse(acquired.wait(.2))
                child.stdin.write('\n'); child.stdin.flush()
                self.assertTrue(acquired.wait(5))
                thread.join(timeout=5)
                self.assertEqual(child.wait(timeout=10),0)
            finally:
                if child.poll() is None: child.kill(); child.wait(timeout=10)
                for pipe in (child.stdin,child.stdout,child.stderr):
                    if pipe: pipe.close()


if __name__ == '__main__': unittest.main()
