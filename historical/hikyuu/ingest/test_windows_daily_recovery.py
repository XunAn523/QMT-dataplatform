from datetime import datetime
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import subprocess
import sys
from urllib.error import URLError
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from historical.hikyuu.ingest.windows_daily_recovery import (permits_snapshot, read, save,
    sources_have_verified_receipts, RecoverySession, phase_is_idle, check_resume_evidence,
    RecoveryEvidencePending, AlreadyVerified, UnexpectedChildExit, is_capture_process_crash)


def journal(**changes):
    value = dict(schema='windows-daily-recovery-v1', trade_day='2026-11-16',
                 revision='a'*40, run_id='b'*32, state='RUNNING',
                 phase='CAPTURING', plan_sha256='c'*64, has_review=False)
    value.update(changes)
    return value


class WindowsRecoveryTests(unittest.TestCase):
    def test_only_known_native_crash_codes_are_retry_candidates(self):
        self.assertTrue(is_capture_process_crash(0xc0000005))
        self.assertTrue(is_capture_process_crash(0xc0000005 - 2**32))
        self.assertFalse(is_capture_process_crash(1))
        self.assertFalse(is_capture_process_crash(2))
        self.assertFalse(is_capture_process_crash(0xc000013a))

    @unittest.skipUnless(os.name == 'nt', 'Windows file locking')
    def test_child_crash_can_resume_only_without_review(self):
        for review, expected in ((False, 'RUNNING'), (True, 'BLOCKED')):
            with self.subTest(review=review), tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
                with self.assertRaises(UnexpectedChildExit):
                    with RecoverySession(directory, '2026-11-16', 'a'*40, Mock()) as session:
                        session.bind_plan('c'*64)
                        if review: session.review()
                        raise UnexpectedChildExit('crash')
                self.assertEqual(read(Path(directory)/'2026-11-16.json')['state'], expected)

    def test_review_and_unknown_writes_refuse_automatic_retry(self):
        self.assertTrue(permits_snapshot({'a':{'status':'SYMBOL_VERIFIED','production_writes':True}}))
        self.assertFalse(permits_snapshot({'a':{'status':'SYMBOL_PARTIAL_REQUIRES_REVIEW','production_writes':False}}))
        self.assertFalse(permits_snapshot({'a':{'status':'SYMBOL_VERIFIED','production_writes':'UNKNOWN'}}))
        self.assertFalse(permits_snapshot(None))

    def test_atomic_journal_preserves_and_checks_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'state.json'
            save(path,journal())
            self.assertEqual(read(path),journal())
            with self.assertRaises(ValueError): save(path,journal(plan_sha256='../bad'))
            self.assertEqual(read(path),journal())

    def test_only_verified_receipts_allow_staged_sources_to_resume(self):
        from historical.hikyuu.ingest.run_terminal_holdings_backfill import save_state
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)/'artifacts/historical/hikyuu/terminal_daily_runs'/('c'*64)/'sources/2026-11-16/000001_SZ'
            root.mkdir(parents=True)
            state=dict(schema='terminal-daily-delivery-state-v1',code='000001.SZ',trade_day='2026-11-16',
                       status='STAGED',bundle_sha256='d'*64)
            save_state(root/'state.json',state)
            self.assertFalse(sources_have_verified_receipts(directory,journal(),{}))
            ack={'d'*64:dict(code='000001.SZ',status='SYMBOL_VERIFIED')}
            self.assertTrue(sources_have_verified_receipts(directory,journal(),ack))
            ack['d'*64]['status']='SYMBOL_PARTIAL_REQUIRES_REVIEW'
            with self.assertRaises(ValueError): sources_have_verified_receipts(directory,journal(),ack)
            (root.parent.parent.parent/'STOP').touch()
            with self.assertRaises(ValueError): sources_have_verified_receipts(directory,journal(),ack)

    def test_resume_checks_real_plan_and_server_ack_before_any_replay(self):
        from historical.hikyuu.ingest.daily_market_run_plan import build_plan, canonical
        from historical.hikyuu.ingest.test_daily_market_run_plan import DailyRunPlanTests
        from historical.hikyuu.ingest.daily_ack_snapshot import SnapshotPublisher
        from historical.hikyuu.ingest.test_daily_ack_snapshot import receipt
        from historical.hikyuu.ingest.test_daily_packed_delivery import LocalSFTP
        from historical.hikyuu.ingest.run_terminal_holdings_backfill import save_state
        from historical.hikyuu.ingest.daily_integrated_recovery import make_status
        day='2026-11-16'; raw=canonical(build_plan(DailyRunPlanTests().catalog(),day))
        sha=hashlib.sha256(raw).hexdigest(); run='b'*32; digest='d'*64
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory).resolve(); remote=root/'remote'; plans=remote/'hikyuu_market_daily_plans'
            plans.mkdir(parents=True)
            (plans/f'plan_{sha}.json').write_bytes(raw)
            (plans/f'reference_{day}.json').write_text(json.dumps(dict(trade_day=day,plan_sha256=sha)))
            runroot=remote/'hikyuu_terminal_daily'/('run_'+sha)
            publisher=SnapshotPublisher(runroot/'hikyuu_terminal_daily_results',sha,day)
            j=journal(plan_sha256=sha,run_id=run)
            source=root/'artifacts/historical/hikyuu/terminal_daily_runs'/sha/'sources'/day/'000001_SZ'
            source.mkdir(parents=True)
            save_state(source/'state.json',dict(schema='terminal-daily-delivery-state-v1',code='000001.SZ',
                trade_day=day,status='STAGED',bundle_sha256=digest))
            with self.assertRaises(RecoveryEvidencePending):
                check_resume_evidence(root,j,remote.as_posix(),LocalSFTP())
            ack=receipt(); ack.update(plan_sha256=sha,trade_day=day,bundle_sha256=digest)
            publisher.add(digest,ack); publisher.flush()
            check_resume_evidence(root,j,remote.as_posix(),LocalSFTP())
            if os.name == 'nt':
                session_root=root/'journal'
                first=RecoverySession(session_root,day,'a'*40,Mock())
                first.__enter__(); first.bind_plan(sha)
                old_id=first.state['run_id']; first.lock.close()
                with RecoverySession(session_root,day,'a'*40,
                        lambda previous:check_resume_evidence(root,previous,remote.as_posix(),LocalSFTP())) as resumed:
                    self.assertEqual(resumed.state['run_id'],old_id)
                    resumed.verified()
            automatic=runroot/'automatic'; automatic.mkdir()
            outcome=make_status(day,sha,run,'VERIFIED',planner_exit=0,manager_exit=0,
                                base_verified=True,reference_finished=True)
            (automatic/'integrated-recovery.json').write_text(json.dumps(outcome))
            with self.assertRaises(AlreadyVerified):
                check_resume_evidence(root,journal(plan_sha256=sha,run_id=run,phase='RECOVERY'),remote.as_posix(),LocalSFTP())
            outcome=make_status(day,sha,run,'INCOMPLETE',planner_exit=0,manager_exit=2,
                                base_verified=True,reference_finished=True)
            (automatic/'integrated-recovery.json').write_text(json.dumps(outcome))
            with self.assertRaisesRegex(ValueError,'integrated recovery requires review'):
                check_resume_evidence(root,journal(plan_sha256=sha,run_id=run,phase='RECOVERY'),remote.as_posix(),LocalSFTP())
            ack['status']='SYMBOL_PARTIAL_REQUIRES_REVIEW'
            publisher.entries={}; publisher.add(digest,ack); publisher.flush()
            with self.assertRaisesRegex(ValueError,'ACK requires review'):
                check_resume_evidence(root,j,remote.as_posix(),LocalSFTP())

    @unittest.skipUnless(os.name == 'nt', 'Windows file locking')
    def test_unclean_exit_resumes_same_identity_only_after_evidence(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            first=RecoverySession(directory,'2026-11-16','a'*40,Mock())
            first.__enter__()
            first.bind_plan('c'*64)
            identity=first.state['run_id']
            first.lock.close()  # Simulate process death; no clean exit callback.
            evidence=Mock()
            with RecoverySession(directory,'2026-11-16','a'*40,evidence) as resumed:
                self.assertEqual(resumed.state['run_id'],identity)
                self.assertEqual(resumed.state['plan_sha256'],'c'*64)
                resumed.verified()
            evidence.assert_called_once()
            self.assertEqual(read(Path(directory)/'2026-11-16.json')['state'],'VERIFIED')

    @unittest.skipUnless(os.name == 'nt', 'Windows file locking')
    def test_review_or_uncertain_evidence_blocks_restart(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            first=RecoverySession(directory,'2026-11-16','a'*40,Mock())
            first.__enter__(); first.bind_plan('c'*64); first.lock.close()
            with self.assertRaises(ValueError):
                RecoverySession(directory,'2026-11-16','a'*40,Mock(side_effect=ValueError('review'))).__enter__()
            self.assertEqual(read(Path(directory)/'2026-11-16.json')['state'],'BLOCKED')
            with self.assertRaises(ValueError):
                RecoverySession(directory,'2026-11-16','a'*40,Mock()).__enter__()

    @unittest.skipUnless(os.name == 'nt', 'Windows file locking')
    def test_explicit_stop_never_starts_or_changes_journal(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory); save(root/'2026-11-16.json',journal()); (root/'STOP').touch()
            with self.assertRaisesRegex(ValueError,'STOP'):
                RecoverySession(root,'2026-11-16','a'*40,Mock()).__enter__()
            self.assertEqual(read(root/'2026-11-16.json'),journal())

    @unittest.skipUnless(os.name == 'nt', 'Windows process and file locking')
    def test_killed_producer_releases_lock_and_retains_run_identity(self):
        program = ("import sys,time; sys.path.insert(0,sys.argv[2]); from historical.hikyuu.ingest.windows_daily_recovery import RecoverySession; "
                   "s=RecoverySession(sys.argv[1],'2026-11-16','a'*40,lambda _:None); "
                   "s.__enter__(); s.bind_plan('c'*64); print(s.state['run_id'],flush=True); time.sleep(60)")
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            child=subprocess.Popen([sys.executable,'-c',program,directory,str(Path(__file__).resolve().parents[3])],stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE,text=True,cwd=Path.cwd())
            try:
                identity=child.stdout.readline().strip()
                self.assertEqual(len(identity),32)
            finally:
                child.terminate(); child.wait(timeout=15)
                child.stdout.close(); child.stderr.close()
            prior=read(Path(directory)/'2026-11-16.json')
            self.assertEqual((prior['state'],prior['run_id']),('RUNNING',identity))
            with RecoverySession(directory,'2026-11-16','a'*40,Mock()) as resumed:
                self.assertEqual(resumed.state['run_id'],identity)
                resumed.verified()

    @unittest.skipUnless(os.name == 'nt', 'Windows file locking')
    def test_orphan_phase_lock_blocks_automatic_restart(self):
        import msvcrt
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            lock=Path(directory)/'artifacts/historical/hikyuu/terminal_daily_runs'/('c'*64)/'runner.lock'
            lock.parent.mkdir(parents=True)
            with lock.open('w+b') as stream:
                stream.write(b'0'); stream.flush(); stream.seek(0)
                msvcrt.locking(stream.fileno(),msvcrt.LK_NBLCK,1)
                try: self.assertFalse(phase_is_idle(directory,journal()))
                finally: stream.seek(0); msvcrt.locking(stream.fileno(),msvcrt.LK_UNLCK,1)
            self.assertTrue(phase_is_idle(directory,journal()))

    def test_phase_output_persists_review_without_suppressing_failure(self):
        from historical.hikyuu.ingest.run_daily_automatic_capture import run_supervised_phase
        process=Mock(stdout=io.StringIO('{"status":"ACK_REQUIRES_REVIEW"}\n'),wait=Mock(return_value=2))
        session=Mock()
        with patch('historical.hikyuu.ingest.run_daily_automatic_capture.subprocess.Popen',return_value=process):
            result=run_supervised_phase(['fake'],session)
        session.review.assert_called_once()
        self.assertEqual(result.returncode,2)

    def test_real_phase_stream_preserves_success_and_failure(self):
        from historical.hikyuu.ingest.run_daily_automatic_capture import run_supervised_phase
        for exit_code in (0, 2):
            session=Mock()
            program="import sys; print('{\"status\":\"ACK_REQUIRES_REVIEW\"}',flush=True); sys.exit("+str(exit_code)+")"
            result=run_supervised_phase([sys.executable,'-c',program],session)
            self.assertEqual(result.returncode,exit_code)
            session.review.assert_called_once()

    def test_environment_wait_retries_connection_but_not_identity_failure(self):
        from historical.hikyuu.ingest import run_daily_automatic_capture as capture
        now=datetime(2026,11,16,16)
        check=Mock(side_effect=[RuntimeError('NO_CONNECTION_CLIENT'),None])
        with patch.object(capture,'today',return_value=now), patch.object(capture,'check_environment',check), patch.object(capture.time,'sleep') as sleep:
            capture.wait_for_supervised_environment('terminal','config','connector','2026-11-16')
        self.assertEqual(check.call_count,2)
        sleep.assert_called_once_with(10)
        with patch.object(capture,'today',return_value=now), patch.object(capture,'check_environment',side_effect=RuntimeError('CONNECTED_DIRECTORY_MISMATCH')):
            with self.assertRaisesRegex(RuntimeError,'CONNECTED_DIRECTORY_MISMATCH'):
                capture.wait_for_supervised_environment('terminal','config','connector','2026-11-16')

    def test_recovery_alert_is_deduplicated_and_unknown_delivery_is_not_resent(self):
        from historical.hikyuu.ingest.run_daily_recovery_alert import notify
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            send=Mock()
            self.assertEqual(notify(directory,'2026-11-16','BLOCKED','webhook',send),'SENT')
            self.assertEqual(notify(directory,'2026-11-16','BLOCKED','webhook',send),'SENT')
            self.assertEqual(send.call_count,1)
            uncertain=Mock(side_effect=TimeoutError('unknown'))
            self.assertEqual(notify(directory,'2026-11-16','ERROR','webhook',uncertain),'SEND_FAILED_OR_UNKNOWN')
            self.assertEqual(notify(directory,'2026-11-16','ERROR','webhook',uncertain),'SEND_FAILED_OR_UNKNOWN')
            self.assertEqual(uncertain.call_count,1)
            retry=Mock(side_effect=[URLError(ConnectionRefusedError()),None])
            self.assertEqual(notify(directory,'2026-11-16','REQUIRES_REVIEW','webhook',retry),'NOT_SENT_RETRYABLE')
            self.assertEqual(notify(directory,'2026-11-16','REQUIRES_REVIEW','webhook',retry),'SENT')
            self.assertEqual(retry.call_count,2)

    @unittest.skipUnless(os.name == 'nt', 'Windows file locking')
    def test_supervised_producer_records_verified_and_does_not_replay(self):
        from historical.hikyuu.ingest import run_daily_automatic_capture as capture
        from historical.qmt_kline.delivery import windows_daily_sftp_cli as cli
        from historical.hikyuu.ingest.daily_integrated_recovery import make_status
        from contextlib import ExitStack
        import json
        day,plan,revision='2026-11-16','c'*64,'a'*40
        ssh,sftp=Mock(),Mock()
        sftp.get_channel.return_value=Mock()
        def remote(_sftp,path,_limit):
            if 'reference_' in path:
                return json.dumps(dict(trade_day=day,reference_status='REFERENCE_RUN_FINISHED')).encode()
            return b'calendar'
        def command(cmd,**kwargs):
            return SimpleNamespace(returncode=0,stdout=json.dumps(dict(
                status='DAILY_MARKET_CALENDAR_CAPTURED_NO_DB_WRITES',plan_sha256=plan,calendar_sha256='d'*64)))
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, ExitStack() as stack:
            root=Path(directory); launcher=root/revision/'run.py'
            argv=['capture','--launcher',str(launcher),'--terminal','terminal','--integrated-recovery',
                  '--supervised-recovery','--recovery-revision',revision]
            patches=[patch('sys.argv',argv),patch.object(Path,'cwd',return_value=root),
                     patch.object(capture,'today',return_value=datetime(2026,11,16,16)),
                     patch.object(capture,'check_environment'),patch.object(capture,'read_remote',side_effect=remote),
                     patch.object(capture,'write_remote'),patch.object(capture,'ensure_dir'),
                     patch.object(capture,'calendar_status',return_value='OPEN'),patch.object(capture,'decode'),
                     patch.object(capture,'run_supervised_phase',return_value=SimpleNamespace(returncode=0)),
                     patch.object(capture.subprocess,'run',side_effect=command),
                     patch.object(capture,'await_outcome',side_effect=lambda *a,**k:make_status(day,plan,k['run_id'],'VERIFIED',
                         planner_exit=0,manager_exit=0,base_verified=True,reference_finished=True)),
                     patch.object(cli,'config_from_environment',return_value=SimpleNamespace(remote_root='/remote/qmt_kline')),
                     patch.object(cli,'connect_sftp',return_value=(ssh,sftp))]
            for item in patches: stack.enter_context(item)
            capture.main()
            state=read(root/'artifacts/historical/hikyuu/automatic_daily_recovery'/f'{day}.json')
            self.assertEqual((state['state'],state['phase'],state['plan_sha256']),('VERIFIED','RECOVERY',plan))
            self.assertEqual(capture.run_supervised_phase.call_count,2)
            capture.main()
            self.assertEqual(capture.run_supervised_phase.call_count,2)


if __name__ == '__main__':
    unittest.main()
