import json
import io
import os
import time
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch

from historical.hikyuu.ingest.daily_integrated_recovery import accepts_prior_finished, await_outcome, complete, decode, make_status


class IntegratedRecoveryTests(unittest.TestCase):
    def test_long_outage_does_not_expire_recovery_handshake(self):
        clock = [0]
        calls = [0]
        def read():
            calls[0] += 1
            if calls[0] == 1:
                clock[0] += 1800
                raise FileNotFoundError('marker not yet published after reconnect')
            return json.dumps(make_status('2026-11-11','a'*64,'c'*32,'VERIFIED',
                              planner_exit=0,manager_exit=0,base_verified=True,
                              reference_finished=True)).encode()
        result = await_outcome(read,Mock(),day='2026-11-11',plan_sha='a'*64,run_id='c'*32,
                               check_day=lambda:'2026-11-11',deadline=4000,
                               clock=lambda:clock[0],sleep=lambda seconds:clock.__setitem__(0,clock[0]+seconds))
        self.assertEqual(result['state'],'VERIFIED')
        self.assertEqual(calls[0],2)
    def test_recovery_logs_provide_separate_counts_and_dates(self):
        from historical.hikyuu.ingest.run_daily_automatic_server import run_recovery_step,supplement_details
        payload=json.dumps(dict(status='SUPPLEMENT_MANAGER_FINISHED',review_or_deferred=2,
                                invalid=1,deferred_examples=[dict(trade_day='2026-11-03',symbols=['001381.SZ'])]))+'\n'
        process=SimpleNamespace(stdout=io.StringIO(payload),wait=lambda:2)
        with patch('historical.hikyuu.ingest.run_daily_automatic_server.subprocess.Popen',return_value=process):
            exit_code,manager=run_recovery_step(['fake'],{'SUPPLEMENT_MANAGER_FINISHED'})
        self.assertEqual(exit_code,2)
        details=supplement_details(dict(counts=dict(deferred=3),deferred_examples=[]),manager)
        self.assertEqual((details['planner_deferred'],details['manager_deferred'],details['invalid']),(3,2,1))
        self.assertEqual(details['dates'],['2026-11-03'])
        self.assertEqual(details['symbols'],['001381.SZ'])

    def test_success_requires_valid_planner_and_manager_summaries(self):
        from historical.hikyuu.ingest.run_daily_automatic_server import recovery_reports_verified
        planner=dict(status='SUPPLEMENT_PLANNING_FINISHED',counts=dict(prepared=1,not_required=0,deferred=0))
        manager=dict(status='SUPPLEMENT_MANAGER_FINISHED',verified=1,review_or_deferred=0,invalid=0)
        self.assertTrue(recovery_reports_verified(planner,manager))
        self.assertFalse(recovery_reports_verified(None,manager))
        self.assertFalse(recovery_reports_verified(planner,None))
        self.assertFalse(recovery_reports_verified(planner,dict(manager,review_or_deferred=1)))
        self.assertFalse(recovery_reports_verified(planner,dict(manager,status='SUPPLEMENT_MANAGER_IDLE')))

    def test_incomplete_reason_distinguishes_base_reference_and_supplement(self):
        from historical.hikyuu.ingest.run_daily_automatic_server import recovery_incomplete_reason
        item=dict(planner_exit=0,manager_exit=0,reference_finished=True,base_verified=False)
        self.assertIn('当天名单',recovery_incomplete_reason(item))
        self.assertNotIn('补采未全部核验',recovery_incomplete_reason(item))
        item.update(base_verified=True,reference_finished=False,manager_exit=2)
        self.assertIn('基础资料未完成',recovery_incomplete_reason(item))
        self.assertIn('补采未全部核验',recovery_incomplete_reason(item))

    def test_live_producer_can_resume_old_phase_markers_after_server_restart(self):
        from historical.hikyuu.ingest.run_daily_automatic_server import active_resume_pair
        day,sha,run='2026-11-11','a'*64,'b'*32
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp); now=time.time()
            identity=dict(schema='daily-producer-v1',trade_day=day,plan_sha256=sha,producer_run_id=run)
            started=root/('producer-started-'+run+'.json'); started.write_text(json.dumps(identity))
            active=root/('producer-active-'+run+'.json'); active.write_text(json.dumps(identity))
            for phase in ('holdings','remaining'):
                path=root/(phase+'-finished-'+'c'*32+'.json')
                path.write_text(json.dumps(dict(trade_day=day,plan_sha256=sha,producer_run_id=run,
                                                phase=phase,exit_code=0)))
                os.utime(path,(now-100,now-100))
            pair=active_resume_pair(root,sha,day,now=now+1)
            self.assertEqual([item['producer_run_id'] for item in pair],[run,run])
            os.utime(started,(now-20,now-20))
            other='d'*32; newer=root/('producer-started-'+other+'.json')
            newer.write_text(json.dumps(dict(identity,producer_run_id=other)))
            os.utime(newer,(now-10,now-10))
            self.assertIsNone(active_resume_pair(root,sha,day,now=now+1))
            newer.unlink()
            os.utime(active,(now-100,now-100))
            self.assertIsNone(active_resume_pair(root,sha,day,now=now+1))

    def test_full_success_requires_every_phase(self):
        summary = dict(missing=0, review=0)
        result = make_status('2026-11-11', 'a'*64, 'c'*32, 'VERIFIED', planner_exit=0, manager_exit=0,
                             base_verified=True, reference_finished=True)
        self.assertTrue(complete(summary, 'REFERENCE_RUN_FINISHED', result))
        self.assertFalse(complete(dict(missing=1, review=0), 'REFERENCE_RUN_FINISHED', result))
        self.assertFalse(complete(dict(missing=0, review=1), 'REFERENCE_RUN_FINISHED', result))
        self.assertFalse(complete(summary, 'REFERENCE_RUN_FAILED', result))
        partial = make_status('2026-11-11', 'a'*64, 'c'*32, 'INCOMPLETE', planner_exit=0, manager_exit=2,
                              base_verified=True, reference_finished=True)
        self.assertFalse(complete(summary, 'REFERENCE_RUN_FINISHED', partial))

    def test_status_is_bound_to_exact_day_and_plan(self):
        running = make_status('2026-11-11', 'a'*64, 'c'*32, 'RUNNING')
        raw = json.dumps(running).encode()
        self.assertEqual(decode(raw, '2026-11-11', 'a'*64, 'c'*32), running)
        with self.assertRaises(ValueError): decode(raw, '2026-11-10', 'a'*64, 'c'*32)
        with self.assertRaises(ValueError): decode(raw, '2026-11-11', 'b'*64, 'c'*32)
        with self.assertRaises(ValueError): decode(raw, '2026-11-11', 'a'*64, 'd'*32)
        with self.assertRaises(ValueError): make_status('2026-11-11', 'a'*64, 'c'*32, 'VERIFIED', planner_exit=0, manager_exit=2,base_verified=True,reference_finished=True)
        with self.assertRaises(ValueError): make_status('2026-11-11', 'a'*64, 'c'*32, 'RUNNING', planner_exit=0)

    def test_prior_completion_must_prove_integrated_recovery(self):
        prior=dict(trade_day='2026-11-11',status='VERIFIED')
        self.assertTrue(accepts_prior_finished(prior,'2026-11-11',integrated=False))
        self.assertFalse(accepts_prior_finished(prior,'2026-11-11',integrated=True))
        prior['integrated_recovery']=make_status('2026-11-11','a'*64,'c'*32,'VERIFIED',
                                                 planner_exit=0,manager_exit=0,base_verified=True,reference_finished=True)
        self.assertTrue(accepts_prior_finished(prior,'2026-11-11',integrated=True))
        self.assertFalse(accepts_prior_finished(prior,'2026-11-10',integrated=True))
        prior['status']='COMPLETED_WITH_REVIEW'
        self.assertFalse(accepts_prior_finished(prior,'2026-11-11',integrated=True))

    def test_capture_waits_for_this_run_and_cannot_accept_prior_completion(self):
        values = [make_status('2026-11-11','a'*64,'d'*32,'VERIFIED',planner_exit=0,manager_exit=0,
                              base_verified=True,reference_finished=True),
                  make_status('2026-11-11','a'*64,'c'*32,'RUNNING'),
                  make_status('2026-11-11','a'*64,'c'*32,'VERIFIED',planner_exit=0,manager_exit=0,
                              base_verified=True,reference_finished=True)]
        capture = Mock()
        clock = [0]
        def sleep(seconds): clock[0] += seconds
        result = await_outcome(lambda:json.dumps(values.pop(0)).encode(), capture,
                               day='2026-11-11',plan_sha='a'*64,run_id='c'*32,
                               check_day=lambda:'2026-11-11',deadline=100,
                               clock=lambda:clock[0],sleep=sleep)
        self.assertEqual(result['state'],'VERIFIED')
        capture.assert_called_once()

    def test_incomplete_recovery_or_timeout_never_reports_success(self):
        partial = make_status('2026-11-11','a'*64,'c'*32,'INCOMPLETE',planner_exit=0,manager_exit=2,
                              base_verified=True,reference_finished=True)
        with self.assertRaisesRegex(RuntimeError,'incomplete'):
            await_outcome(lambda:json.dumps(partial).encode(),lambda:None,day='2026-11-11',
                          plan_sha='a'*64,run_id='c'*32,check_day=lambda:'2026-11-11',deadline=10,
                          clock=lambda:0,sleep=lambda _:None)
        clock=[0]
        def sleep(seconds): clock[0] += seconds
        with self.assertRaises(TimeoutError):
            await_outcome(lambda:(_ for _ in ()).throw(FileNotFoundError()),lambda:None,
                          day='2026-11-11',plan_sha='a'*64,run_id='c'*32,
                          check_day=lambda:'2026-11-11',deadline=10,clock=lambda:clock[0],sleep=sleep)

    def test_daily_supervisor_drains_original_worker_and_waits_for_recovery(self):
        self._supervisor_test(manager_exit=0, expected='VERIFIED')
        self._supervisor_test(manager_exit=2, expected='INCOMPLETE')
        self._supervisor_test(manager_exit=0, expected='INCOMPLETE', stopped=True)
        self._supervisor_test(manager_exit=0, expected='VERIFIED', resumed=True)

    def test_terminal_waits_for_integrated_marker_after_both_daily_phases(self):
        from historical.hikyuu.ingest import run_daily_automatic_capture as module
        from historical.hikyuu.ingest.daily_automation import ZONE
        from historical.hikyuu.ingest.daily_integrated_recovery import await_outcome as real_wait
        from historical.qmt_kline.delivery import windows_daily_sftp_cli as cli
        sha,day,producer='a'*64,'2026-11-06','b'*32
        marker=[make_status(day,sha,producer,'RUNNING'),
                make_status(day,sha,producer,'VERIFIED',planner_exit=0,manager_exit=0,
                            base_verified=True,reference_finished=True)]
        channel=MagicMock(); sftp=MagicMock(); sftp.get_channel.return_value=channel; ssh=MagicMock()
        def remote(_sftp,path,_limit):
            if path.endswith('reference_'+day+'.json'):
                return json.dumps(dict(trade_day=day,reference_status='REFERENCE_RUN_FINISHED')).encode()
            if path.endswith('integrated-recovery.json'):
                return json.dumps(marker.pop(0)).encode()
            return b'calendar'
        commands=[]; published=[]
        def run(command,**kwargs):
            commands.append(command)
            if 'capture_daily_market_calendar' in command:
                return SimpleNamespace(stdout=json.dumps(dict(status='DAILY_MARKET_CALENDAR_CAPTURED_NO_DB_WRITES',
                                                              plan_sha256=sha,calendar_sha256='c'*64)),returncode=0)
            return SimpleNamespace(returncode=0)
        def wait(*args,**kwargs): return real_wait(*args,**kwargs,sleep=lambda _:None)
        with ExitStack() as stack:
            patches=[patch.object(module,'today',return_value=datetime(2026,11,6,16,0,tzinfo=ZONE)),
                     patch.object(module.uuid,'uuid4',return_value=SimpleNamespace(hex=producer)),
                     patch.object(module,'read_remote',side_effect=remote),
                     patch.object(module,'write_remote',side_effect=lambda _s,_p,payload:published.append(json.loads(payload))),
                     patch.object(module,'ensure_dir'),patch.object(module,'calendar_status',return_value='OPEN'),
                     patch.object(module,'decode',return_value={}),patch.object(module,'await_outcome',side_effect=wait),
                     patch.object(module.subprocess,'run',side_effect=run),
                     patch.object(cli,'config_from_environment',return_value=SimpleNamespace(remote_root='/remote/qmt_kline')),
                     patch.object(cli,'connect_sftp',return_value=(ssh,sftp)),
                     patch('sys.argv',['capture','--launcher','launcher','--terminal','terminal','--integrated-recovery'])]
            for item in patches: stack.enter_context(item)
            module.main()
        self.assertEqual([x['phase'] for x in published if 'phase' in x],['holdings','remaining'])
        self.assertTrue(all(x['producer_run_id']==producer for x in published))
        self.assertGreaterEqual(sum(x.get('schema')=='daily-producer-v1' for x in published),2)
        self.assertGreaterEqual(sftp.utime.call_count,1)
        self.assertEqual(sum('run_daily_market_capture' in x for x in commands),2)
        self.assertEqual(sum('run_daily_supplement_capture' in x for x in commands),1)

    def test_historical_missing_long_periods_cannot_be_marked_complete(self):
        from historical.hikyuu.ingest.daily_market_bundle import bundle_files, sha
        from historical.hikyuu.ingest.daily_market_process_symbol import process_symbol
        from historical.hikyuu.ingest.daily_market_supplement_coordinator import summarize
        from historical.hikyuu.ingest.test_daily_market_bundle import DailyMarketBundleTests
        from historical.hikyuu.ingest.test_daily_market_process_symbol import FakeDB
        from contextlib import nullcontext
        fixture=DailyMarketBundleTests()
        zone=module_zone()
        report, raw=fixture.capture(datetime(2026,11,5,16,tzinfo=zone))
        files=bundle_files(report,raw)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            folder=Path(tmp)/'source'; folder.mkdir()
            for name,data in files.items(): (folder/name).write_bytes(data)
            result=process_symbol(FakeDB(),folder,sha(files['bundle.json']),Path(tmp)/'work',
                                  allowed_symbols={'000001.SH'},calendar_check=lambda *_:True,
                                  lock_factory=lambda _:nullcontext())
        self.assertEqual(result['status'],'SYMBOL_PARTIAL_REQUIRES_REVIEW')
        self.assertEqual(sum(p['status']=='SOURCE_REVIEW_REQUIRED' for p in result['periods']),5)
        self.assertTrue(all(p.get('source_reason')=='RETROSPECTIVE_ASOF_UNAVAILABLE'
                            for p in result['periods'] if p['status']=='SOURCE_REVIEW_REQUIRED'))
        self.assertEqual(summarize(['000001.SH'],{'a':result},'2026-11-04')['review'],1)

    def test_completed_recovery_sends_one_correction_even_if_no_symbols_were_missing(self):
        from historical.hikyuu.ingest.daily_automation import notify_once
        summary=dict(phase='market',trade_day='2026-11-11',total=1,verified=1,
                     review=0,missing=0,status='INCOMPLETE')
        sender=Mock()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            notify_once(tmp,summary,'test',sender)
            summary['status']='VERIFIED'
            notify_once(tmp,summary,'test',sender)
            notify_once(tmp,summary,'test',sender)
        self.assertEqual(sender.call_count,2)

    def _supervisor_test(self, *, manager_exit, expected, stopped=False, resumed=False):
        from historical.hikyuu.ingest import run_daily_automatic_server as module
        from historical.hikyuu.ingest import run_daily_market_delivery as delivery
        from historical.hikyuu.ingest.daily_automation import ZONE
        import hikyuu_daily_wecom
        sha, day, producer = 'a'*64, '2026-11-06', 'b'*32
        plan = dict(trade_day=day,holdings=['600519.SH'],
                    securities=[dict(symbol='600519.SH',category='stock')])
        entries = {'one':dict(code='600519.SH',status='SYMBOL_VERIFIED')}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp, ExitStack() as stack:
            root=Path(tmp)
            (root/('reference_'+day+'.json')).write_text(json.dumps(dict(plan_sha256=sha)))
            (root/('plan_'+sha+'.json')).write_text('{}')
            (root/('calendar_'+'c'*64+'.json')).write_text(json.dumps(dict(plan_sha256=sha,trade_day=day)))
            marker=root/('run_'+sha)/'hikyuu_terminal_daily_results'
            marker.parent.joinpath('automatic').mkdir(parents=True)
            if resumed:
                automatic=marker.parent/'automatic'; now=time.time()
                identity=dict(schema='daily-producer-v1',trade_day=day,plan_sha256=sha,producer_run_id=producer)
                for name in ('producer-started-','producer-active-'):
                    (automatic/(name+producer+'.json')).write_text(json.dumps(identity))
                for phase in ('holdings','remaining'):
                    old=automatic/(phase+'-finished-'+'c'*32+'.json')
                    old.write_text(json.dumps(dict(trade_day=day,plan_sha256=sha,producer_run_id=producer,
                                                   phase=phase,exit_code=0)))
                    os.utime(old,(now-100,now-100))
            worker=MagicMock(); worker.poll.return_value=None
            if stopped: worker.wait.side_effect=lambda: setattr(module,'STOP',True)
            reader=SimpleNamespace(entries=entries,refresh=MagicMock())
            def spawn(command, **kwargs):
                if 'run_daily_market_worker' in command:
                    return worker
                worker.wait.assert_called_once()
                if 'prepare_daily_market_supplements' in command:
                    result=dict(status='SUPPLEMENT_PLANNING_FINISHED',counts=dict(prepared=1,not_required=0,deferred=0))
                    code=0
                else:
                    result=dict(status='SUPPLEMENT_MANAGER_FINISHED',verified=1,
                                review_or_deferred=0 if manager_exit==0 else 1,invalid=0)
                    code=manager_exit
                return SimpleNamespace(stdout=io.StringIO(json.dumps(result)+'\n'),wait=lambda:code)
            patches=[
                patch.dict('sys.modules',{'fcntl':SimpleNamespace(flock=lambda *a:None,LOCK_EX=1,LOCK_NB=2)}),
                patch.object(module,'os',SimpleNamespace(name='posix',geteuid=lambda:0)),
                patch.object(module,'today',return_value=datetime(2026,11,6,16,0,tzinfo=ZONE)),
                patch.object(module.signal,'signal'),patch.object(module,'STOP',False),
                patch.object(delivery,'PLAN_ROOT',root),patch.object(delivery,'CALENDAR_ROOT',root),
                patch.object(delivery,'RUN_ROOT',root),patch.object(delivery,'CONTROL',root),
                patch.object(module,'load_plan',return_value=plan),patch.object(module,'load_calendar',return_value={}),
                patch.object(module,'calendar_status',return_value='OPEN'),
                patch.object(module,'wait_for_reference',return_value='REFERENCE_RUN_FINISHED'),
                patch.object(module,'retire_previous_receivers'),patch.object(module,'SnapshotReader',return_value=reader),
                patch.object(module.subprocess,'Popen',side_effect=spawn),
                patch.object(hikyuu_daily_wecom,'credential_webhook',return_value='secret'),
                patch.object(hikyuu_daily_wecom,'send_wecom'),
                patch('sys.argv',['auto','--launcher',str(root/'run.py'),'--integrated-recovery'])]
            if not resumed:
                patches.append(patch.object(module,'phase_result',return_value=dict(exit_code=0,producer_run_id=producer)))
            for item in patches: stack.enter_context(item)
            self.assertEqual(module.main(),0 if expected=='VERIFIED' else 2)
            recovery_file=marker.parent/'automatic'/'integrated-recovery.json'
            if stopped:
                self.assertFalse(recovery_file.exists())
            else:
                value=json.loads(recovery_file.read_text())
                self.assertEqual(value['state'],expected)
                self.assertEqual(value['producer_run_id'],producer)
            self.assertEqual((root/'automatic'/day/'finished.json').exists(),expected=='VERIFIED')
            summary=json.loads((root/'automatic'/day/'market-result.json').read_text())
            self.assertEqual(summary['status'],expected)


def module_zone():
    from datetime import timedelta, timezone
    return timezone(timedelta(hours=8))


if __name__ == '__main__': unittest.main()
