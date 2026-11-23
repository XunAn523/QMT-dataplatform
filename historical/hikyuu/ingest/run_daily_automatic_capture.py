"""Windows scheduled entry; fixed release, holdings ACK drain before remaining."""
import argparse
import errno
import json
import os
from pathlib import Path
import posixpath
import re
import subprocess
import sys
import time
import uuid

from historical.hikyuu.ingest.daily_automation import REFERENCE_LABELS, today, calendar_status
from historical.hikyuu.ingest.daily_market_calendar_bundle import decode
from historical.hikyuu.ingest.daily_integrated_recovery import NAME as RECOVERY_MARKER, await_outcome
from historical.hikyuu.ingest.inspect_terminal_market_universe import read_remote, write_remote
from historical.hikyuu.ingest.run_terminal_market_backfill import ensure_dir
from historical.hikyuu.ingest.daily_transport_retry import retry_daily_transport as retry_transport
from historical.hikyuu.ingest.daily_run_result import transient_transport


def ensure_producer_directories(sftp, parent, plan_sha256):
    """Allow a producer to create the handoff if it starts before the worker."""
    if not re.fullmatch(r'[0-9a-f]{64}', plan_sha256):
        raise ValueError('Invalid producer plan identity')
    run = posixpath.join(parent, 'hikyuu_terminal_daily', 'run_' + plan_sha256)
    ensure_dir(sftp, run)
    directory = posixpath.join(run, 'automatic')
    ensure_dir(sftp, directory)
    return directory


def run_supervised_phase(command, session):
    """Forward output and persist review evidence before considering a resume."""
    from types import SimpleNamespace
    process = subprocess.Popen(command, stdout=subprocess.PIPE, text=True,
                               encoding='utf-8', errors='replace', bufsize=1)
    try:
        for line in process.stdout:
            print(line, end='', flush=True)
            try:
                value = json.loads(line)
            except (TypeError, ValueError):
                continue
            if isinstance(value, dict):
                status = value.get('status', '')
                counts = value.get('ack_counts')
                if (status in ('ACK_REQUIRES_REVIEW', 'CAPTURE_REQUIRES_REVIEW',
                               'UPLOAD_REQUIRES_REVIEW', 'DAILY_CAPTURE_STOPPED',
                               'TRADING_DAY_UNCONFIRMED')
                        or (isinstance(counts, dict) and counts.get('ACK_REQUIRES_REVIEW', 0))):
                    session.review()
        return SimpleNamespace(returncode=process.wait())
    except BaseException:
        if process.poll() is None:
            process.terminate()
        process.wait()
        raise
    finally:
        process.stdout.close()


def check_environment(terminal, config, connector):
    """Exercise scheduled-user credentials and QMT without downloading data."""
    import socket
    from xtquant import xtdata
    from historical.hikyuu.ingest.collect_terminal_sample import verify_connection
    from historical.hikyuu.ingest.history_worker_attestation import history_guard
    from historical.hikyuu.ingest.run_daily_market_capture import HISTORY_SHA
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run on the approved terminal host')
    repo = Path.cwd()
    history = repo / 'artifacts/historical/hikyuu/terminal_market_backfill' / HISTORY_SHA
    ssh = sftp = None
    try:
        with history_guard(history, HISTORY_SHA, repo / 'historical/hikyuu/ingest') as mode:
            verify_connection(xtdata, terminal.resolve(strict=True))
            ssh, sftp = connector(config)
            sftp.get_channel().settimeout(30)
            sftp.stat(posixpath.join(posixpath.dirname(config.remote_root), 'hikyuu_market_daily_plans'))
            print(json.dumps(dict(status='AUTOMATIC_CAPTURE_ENVIRONMENT_READY',
                                  history_mode=mode, qmt_connected=True, sftp_authenticated=True,
                                  market_data_downloaded=False, production_writes=False)), flush=True)
    finally:
        if sftp is not None: sftp.close()
        if ssh is not None: ssh.close()
        xtdata.disconnect()


def wait_for_supervised_environment(terminal, config, connector, day):
    """Wait for QMT and transport; never retry invalid identities or credentials."""
    while True:
        current = today()
        if current.date().isoformat() != day or (current.hour, current.minute) >= (23, 30):
            raise RuntimeError('Daily environment recovery window ended')
        try:
            check_environment(terminal, config, connector)
            return
        except Exception as exc:
            if not transient_transport(exc) and not (type(exc) is RuntimeError and str(exc) == 'NO_CONNECTION_CLIENT'):
                raise
            print(json.dumps(dict(status='AUTOMATIC_WAITING_FOR_ENVIRONMENT',
                                  error_type=type(exc).__name__)), flush=True)
            time.sleep(10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--launcher', required=True, type=Path)
    parser.add_argument('--terminal', required=True, type=Path)
    parser.add_argument('--check-only', action='store_true')
    parser.add_argument('--integrated-recovery', action='store_true')
    parser.add_argument('--supervised-recovery', action='store_true')
    parser.add_argument('--recovery-revision')
    args = parser.parse_args()
    now = today()
    if not args.check_only and (now.hour, now.minute) < (15, 30):
        raise RuntimeError('Automatic daily begins at 15:30 Asia/Shanghai')
    day = now.date().isoformat()
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp
    config = config_from_environment(os.environ)
    parent = posixpath.dirname(config.remote_root)
    if posixpath.basename(config.remote_root) != 'qmt_kline':
        raise ValueError('Unexpected delivery root')
    if args.check_only:
        check_environment(args.terminal, config, connect_sftp)
        return
    if args.supervised_recovery:
        if not args.integrated_recovery or os.name != 'nt' or not re.fullmatch(r'[0-9a-f]{40}', args.recovery_revision or ''):
            raise ValueError('Supervised recovery requires the fixed Windows release')
        if args.launcher.parent.name != args.recovery_revision:
            raise ValueError('Supervised recovery release differs')
        from historical.hikyuu.ingest.windows_daily_recovery import RecoverySession, AlreadyVerified, RecoveryEvidencePending, check_resume_evidence, phase_is_idle
        root = Path.cwd() / 'artifacts/historical/hikyuu/automatic_daily_recovery'
        def resume_check(previous):
            # A connection outage is not permission to skip evidence checks.
            pending_attempts = 0
            while True:
                current = today()
                if current.date().isoformat() != day or (current.hour, current.minute) >= (23, 30):
                    raise RuntimeError('Recovery evidence window ended')
                ssh = sftp = None
                try:
                    if not phase_is_idle(Path.cwd(), previous):
                        raise TimeoutError('Previous capture process is still active')
                    ssh, sftp = connect_sftp(config)
                    sftp.get_channel().settimeout(30)
                    check_resume_evidence(Path.cwd(), previous, parent, sftp)
                    return
                except RecoveryEvidencePending:
                    pending_attempts += 1
                    if pending_attempts >= 24:
                        raise ValueError('Recovery ACKs require review') from None
                    time.sleep(5)
                except Exception as exc:
                    if not transient_transport(exc) and getattr(exc, 'errno', None) != errno.ENOENT:
                        raise
                    time.sleep(10)
                finally:
                    if sftp is not None: sftp.close()
                    if ssh is not None: ssh.close()
        try:
            with RecoverySession(root, day, args.recovery_revision, resume_check) as session:
                wait_for_supervised_environment(args.terminal, config, connect_sftp, day)
                return capture(args, day, config, parent, connect_sftp, session)
        except AlreadyVerified:
            print('AUTOMATIC_DAY_ALREADY_VERIFIED', flush=True)
            return
    return capture(args, day, config, parent, connect_sftp, None)


def capture(args, day, config, parent, connect_sftp, session):
    while True:
        ssh = sftp = None
        try:
            ssh, sftp = connect_sftp(config)
            sftp.get_channel().settimeout(30)
            reference = json.loads(read_remote(sftp, posixpath.join(parent, 'hikyuu_market_daily_plans',
                                                  'reference_' + day + '.json'), 4096))
            if reference.get('trade_day') != day:
                raise ValueError('Reference day differs')
            reference_status = reference.get('reference_status', 'REFERENCE_UNKNOWN_AT_PLAN')
            if reference_status not in REFERENCE_LABELS:
                raise ValueError('Reference signal is invalid')
            print(json.dumps(dict(status='AUTOMATIC_REFERENCE_SIGNAL_RECEIVED', trade_day=day,
                                  reference_status=reference_status), ensure_ascii=True), flush=True)
            break
        except Exception as exc:
            if not transient_transport(exc) and getattr(exc, 'errno', None) != errno.ENOENT:
                raise
            current = today()
            if current.date().isoformat() != day or (current.hour,current.minute) >= (23,30):
                raise RuntimeError('Daily plan or connection unavailable') from None
            time.sleep(10)
        finally:
            if sftp is not None: sftp.close()
            if ssh is not None: ssh.close()
    # Capture command emits a hash-bound calendar identity; no credentials in output.
    while True:
        completed = subprocess.run([sys.executable, '-u', str(args.launcher), 'capture_daily_market_calendar',
                                    '--terminal', str(args.terminal), '--trade-day', day],
                                   stdout=subprocess.PIPE, text=True, encoding='utf-8')
        if completed.returncode != 75: break
        current = today()
        if current.date().isoformat() != day or (current.hour,current.minute) >= (23,30):
            raise RuntimeError('Daily calendar recovery window ended')
        time.sleep(10)
    if completed.returncode:
        raise RuntimeError('Daily calendar capture failed')
    evidence = None
    for line in completed.stdout.splitlines():
        try: value = json.loads(line)
        except ValueError: continue
        if value.get('status') == 'DAILY_MARKET_CALENDAR_CAPTURED_NO_DB_WRITES': evidence = value
    if evidence is None: raise RuntimeError('Calendar command produced no result')
    sha, calendar_sha = evidence['plan_sha256'], evidence['calendar_sha256']
    def read_calendar():
        ssh, sftp = connect_sftp(config)
        try:
            return read_remote(sftp, posixpath.join(parent, 'hikyuu_market_daily_calendars',
                               'calendar_' + calendar_sha + '.json'), 65536)
        finally:
            sftp.close(); ssh.close()
    payload = retry_transport(read_calendar, reset=lambda:None)
    if calendar_status(decode(payload, calendar_sha, sha, day)) != 'OPEN':
        print('AUTOMATIC_CALENDAR_UNCONFIRMED_NO_CAPTURE', flush=True)
        return
    if session is not None:
        session.bind_plan(sha)
    producer_run_id = session.state['run_id'] if session is not None else uuid.uuid4().hex
    producer_identity = json.dumps(dict(schema='daily-producer-v1',trade_day=day,plan_sha256=sha,
                                        producer_run_id=producer_run_id),sort_keys=True).encode()
    def publish_producer_start():
        ssh, sftp = connect_sftp(config)
        try:
            sftp.get_channel().settimeout(30)
            directory=ensure_producer_directories(sftp,parent,sha)
            write_remote(sftp,posixpath.join(directory,'producer-started-'+producer_run_id+'.json'),producer_identity)
        finally:
            sftp.close(); ssh.close()
    if args.integrated_recovery:
        retry_transport(publish_producer_start,reset=lambda:None)
    for phase in ('holdings', 'remaining'):
        if today().date().isoformat() != day: raise RuntimeError('Source day changed')
        command = [sys.executable, '-u', str(args.launcher), 'run_daily_market_capture',
                   '--terminal', str(args.terminal), '--plan-sha256', sha, '--calendar-sha256', calendar_sha,
                   '--phase', phase, '--require-same-day', '--max-inflight', '64', '--packed-delivery']
        if phase == 'remaining': command += ['--upload-workers', '4']
        result = run_supervised_phase(command, session) if session is not None else subprocess.run(command)
        if session is not None:
            from historical.hikyuu.ingest.windows_daily_recovery import UnexpectedChildExit, is_capture_process_crash
            if is_capture_process_crash(result.returncode) and not session.state['has_review']:
                raise UnexpectedChildExit('Capture process crashed; recovery must validate receipts')
        # A completion marker never authorizes writes or claims successful publication.
        # Server derives both notifications exclusively from validated SQL ACKs.
        payload = json.dumps(dict(plan_sha256=sha, trade_day=day, phase=phase,
                                  exit_code=result.returncode,producer_run_id=producer_run_id)).encode()
        marker_name = phase + '-finished-' + uuid.uuid4().hex + '.json'
        def publish_marker():
            ssh, sftp = connect_sftp(config)
            try:
                sftp.get_channel().settimeout(30)
                directory = posixpath.join(parent, 'hikyuu_terminal_daily', 'run_' + sha, 'automatic')
                ensure_dir(sftp, directory)
                write_remote(sftp, posixpath.join(directory, marker_name), payload)
            finally:
                sftp.close(); ssh.close()
        retry_transport(publish_marker, reset=lambda:None)
        if result.returncode:
            print(json.dumps(dict(status='AUTOMATIC_PHASE_CAPTURE_INCOMPLETE', phase=phase)), flush=True)
            # Preserve STOP/ambiguous states. Do not launch more work after a failed phase.
            raise RuntimeError('Capture phase incomplete; inspect retained checkpoints')
    if not args.integrated_recovery:
        return
    if session is not None:
        session.wait_for_recovery()
    def read_recovery():
        ssh, sftp = connect_sftp(config)
        try:
            sftp.get_channel().settimeout(30)
            directory=posixpath.join(parent,'hikyuu_terminal_daily','run_'+sha,'automatic')
            active=posixpath.join(directory,'producer-active-'+producer_run_id+'.json')
            write_remote(sftp,active,producer_identity)
            sftp.utime(active,None)
            path = posixpath.join(directory,RECOVERY_MARKER)
            return read_remote(sftp,path,4096)
        finally:
            sftp.close(); ssh.close()
    def capture_recovery():
        result = subprocess.run([sys.executable,'-u',str(args.launcher),'run_daily_supplement_capture',
                                 '--launcher',str(args.launcher),'--terminal',str(args.terminal),'--integrated'])
        if result.returncode:
            print(json.dumps(dict(status='INTEGRATED_CAPTURE_RETRY_PENDING',exit_code=result.returncode)),flush=True)
    now = today()
    end = now.replace(hour=23,minute=30,second=0,microsecond=0)
    deadline = time.monotonic() + max(0, (end-now).total_seconds())
    outcome = await_outcome(lambda:retry_transport(read_recovery,reset=lambda:None),capture_recovery,day=day,plan_sha=sha,run_id=producer_run_id,
                            check_day=lambda:today().date().isoformat(),deadline=deadline)
    if session is not None:
        session.verified()
    print(json.dumps(dict(status='AUTOMATIC_DAILY_ALL_VERIFIED', recovery=outcome)),flush=True)


def run_with_error_report():
    try:
        main()
    except Exception as exc:
        print(json.dumps(dict(status='AUTOMATIC_CAPTURE_ERROR', error_type=type(exc).__name__)), flush=True)
        raise


if __name__ == '__main__':
    run_with_error_report()
