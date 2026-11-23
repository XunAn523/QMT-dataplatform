"""One market-data producer, bounded independent upload connections, batched ACKs."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import threading
import time

from historical.hikyuu.ingest.daily_capture_timing import Timings, TimedAPI, TimedSFTP
from historical.hikyuu.ingest.daily_market_capture_queue import (
    capture_and_deliver, deliver_staged, SourceDayRollover,
)
from historical.hikyuu.ingest.daily_packed_delivery import deliver_packed
from historical.hikyuu.ingest.daily_market_backpressure import DeliveryWindow
from historical.hikyuu.ingest.daily_ack_snapshot import SnapshotReader
from historical.hikyuu.ingest.daily_market_calendar import valid_open
from historical.hikyuu.ingest.daily_transport_retry import retry_daily_transport as retry_transport


def pipeline(symbols, prepare, upload, window, *, workers, stopped, emit,
             clock=time.monotonic, stall_seconds=900):
    """Reservations include uploads AND delivered-but-unconfirmed sources.

    prepare runs exclusively in this thread. Each distinct symbol gets at most
    one upload future; executor joins before caller releases the daily runner lock.
    """
    if len(symbols)!=len(set(symbols)) or not 1<=workers<=8 or window.limit<workers:
        raise ValueError('Invalid pipeline bounds or duplicate securities')
    counts = Counter()
    active = {}
    start = last_progress = last_report = clock()
    previous_fresh = previous_acks = 0
    interrupted = False

    def accept(code, result):
        nonlocal last_progress
        if result.get('status')!='DELIVERED_NOT_PUBLISHED':
            raise ValueError('Upload returned a non-delivery result')
        window.add(code,result['bundle_sha256'])
        counts['delivered'] += 1
        counts['replay' if result.get('replay') else 'fresh'] += 1
        last_progress = clock()

    def collect(block=False):
        if not active: return
        done,_ = wait(active,timeout=0.2 if block else 0,return_when=FIRST_COMPLETED)
        for future in done:
            code = active.pop(future)
            try:
                result,timing = future.result()
                accept(code,result)
                emit(dict(status='DAILY_UPLOAD_TIMING',code=code,**timing))
            except Exception as exc:
                counts['UPLOAD_REQUIRES_REVIEW'] += 1
                emit(dict(status='UPLOAD_REQUIRES_REVIEW',code=code,error_type=type(exc).__name__,
                          source_retained=True,production_writes=False))

    def progress(force=False):
        nonlocal last_report,previous_fresh,previous_acks
        now = clock()
        if not force and now-last_report<30: return
        seconds = max(now-last_report,0.000001)
        acks = sum(window.counts.values())
        emit(dict(status='DAILY_PIPELINE_PROGRESS',counts=dict(counts),ack_counts=dict(window.counts),
                  uploads_pending=len(active),ack_pending=len(window.pending),
                  fresh_deliveries_per_minute=round((counts['fresh']-previous_fresh)*60/seconds,2),
                  final_results_per_minute=round((acks-previous_acks)*60/seconds,2),
                  interval_seconds=round(seconds,2),elapsed_seconds=round(now-start,2)))
        last_report,previous_fresh,previous_acks = now,counts['fresh'],acks

    def poll():
        nonlocal last_progress
        started = clock()
        progress = window.poll()
        finished = clock()
        if progress: last_progress = finished
        elif getattr(window,'exclude_blocked_polls',False) and finished-started>=30:
            last_progress += finished-started
        if clock()-last_progress>stall_seconds:
            raise TimeoutError('Daily pipeline stalled; durable stages retained')

    with ThreadPoolExecutor(max_workers=workers) as executor:
        try:
            for index,code in enumerate(symbols,1):
                while len(active)>=workers*2 or len(active)+len(window.pending)>=window.limit:
                    if stopped(): break
                    collect(block=True)
                    poll()
                    progress()
                    if not active and len(window.pending)>=window.limit: time.sleep(0.2)
                if stopped():
                    interrupted = True
                    break
                window.check_running()
                collect()
                try:
                    state = prepare(code)
                    if state['status']=='DELIVERED_NOT_PUBLISHED' and not state.get('recheck_delivery'):
                        accept(code,dict(state,replay=True))
                    elif state['status']=='STAGED' or (state['status']=='DELIVERED_NOT_PUBLISHED' and state.get('recheck_delivery')):
                        active[executor.submit(upload,code)] = code
                    else: raise ValueError('Unexpected source stage status')
                except SourceDayRollover:
                    interrupted = True
                    emit(dict(status='DAILY_SOURCE_DAY_ROLLOVER',code=code))
                    break
                except Exception as exc:
                    counts['CAPTURE_REQUIRES_REVIEW'] += 1
                    emit(dict(status='CAPTURE_REQUIRES_REVIEW',code=code,error_type=type(exc).__name__))
                    if stopped():
                        interrupted = True
                        break
                if index%25==0:
                    emit(dict(status='DAILY_CAPTURE_PROGRESS',completed=index,total=len(symbols),counts=dict(counts)))
                progress()
        finally:
            # Drain already-submitted uploads even on STOP or a failed ACK read.
            # A failed/uncertain upload leaves STAGED source state for resume.
            while active: collect(block=True)
        if not interrupted and not stopped():
            while window.pending:
                if stopped():
                    interrupted = True
                    break
                poll()
                progress()
                if window.pending: time.sleep(0.2)
        progress(force=True)
    return dict(status='DAILY_CAPTURE_STOPPED' if interrupted or stopped() else 'DAILY_CAPTURE_FINISHED_NOT_PUBLICATION_CONFIRMATION',
                counts=dict(counts),ack_counts=dict(window.counts),ack_pending=len(window.pending),
                production_writes=False,cache_deleted=False)


def run_pipelined(*, api, plan, calendar, symbols, at, control, shared, check_history,
                  sftp, run_root, remote_root, connector, workers, limit, require_same_day, emit, source_root=None, source_attempt=None):
    import posixpath
    sftp.get_channel().settimeout(30)
    reader = SnapshotReader(sftp,posixpath.join(run_root,'hikyuu_terminal_daily_results'),
                            control.name,plan['trade_day'])
    local = threading.local()
    connections = []
    connection_lock = threading.Lock()
    def reset_reader():
        if reader.sftp is not None:
            reader.sftp.close()
        reader.sftp = None
    def read_ack():
        if reader.sftp is None:
            ssh,client = connector()
            with connection_lock: connections.append((ssh,client))
            client.get_channel().settimeout(30)
            reader.sftp = client
        try:
            return reader.refresh()
        except FileNotFoundError as exc:
            # The receiver recreates the snapshot after restart. Missing at this
            # point is readiness, not permission to infer any ACK.
            raise ConnectionError('Daily ACK snapshot not yet available') from exc
    def refresh_ack():
        return retry_transport(read_ack, reset=reset_reader, check=check_history, emit=emit)
    window = DeliveryWindow(control.name,plan['trade_day'],limit,reader.get,check_history,emit,
                            refresh=refresh_ack,exclude_blocked_polls=True)
    root = source_root if source_root is not None else control/'sources'
    def prepare(code):
        check_history()
        if not valid_open(calendar,code[-2:],plan['trade_day']):
            raise ValueError('Trading day unconfirmed')
        timing = Timings()
        result = capture_and_deliver(TimedAPI(api,timing),code,plan['trade_day'],at,root,
            lock_factory=shared,deliver=None,require_same_day=require_same_day,timings=timing,stage_only=True,
            source_attempt=source_attempt)
        if result.get('replay') and reader.get(result['bundle_sha256']) is None:
            result['recheck_delivery'] = True
        if not result.get('replay'):
            emit(dict(status='DAILY_SOURCE_TIMING',code=code,stages=timing.snapshot()))
        return result
    def upload_once(code):
        if not hasattr(local,'sftp'):
            ssh,client = connector()
            try: client.get_channel().settimeout(30)
            except Exception:
                client.close()
                ssh.close()
                raise
            local.sftp,local.ssh = client,ssh
            with connection_lock: connections.append((ssh,client))
        timing = Timings()
        started = time.monotonic()
        try:
            result = deliver_staged(code,plan['trade_day'],root,
                lambda files:deliver_packed(TimedSFTP(local.sftp,timing),remote_root,files),timing,
                recheck_delivered=True)
        except Exception:
            # Discard the stream. A retry verifies the immutable final archive
            # before deciding whether any bytes need uploading again.
            local.sftp.close()
            local.ssh.close()
            del local.sftp
            raise
        return result,dict(elapsed_seconds=round(time.monotonic()-started,6),stages=timing.snapshot())
    def upload(code):
        return retry_transport(lambda:upload_once(code), reset=lambda:None,
                               check=check_history, emit=emit)
    try:
        refresh_ack()  # Refuse a missing/incompatible snapshot before capture.
        return pipeline(symbols,prepare,upload,window,workers=workers,
                        stopped=lambda:(control/'STOP').exists(),emit=emit)
    finally:
        for ssh,client in connections:
            try: client.close()
            finally: ssh.close()
