"""Opt-in bounded read-only session observer. Never deploys or starts a source SDK.

Three continuous derived WS connections; four originals probed serially through
one extra slot. Formal monitoring is read, never executed or disabled. Market
correctness remains UNVERIFIED; raw evidence is retained for offline analysis.
"""
from __future__ import annotations
import argparse
import base64
from collections import Counter
from datetime import datetime, timezone, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading
import time
import zlib

from scripts.verify.prepare_next_session_acceptance import (
    BASE, SYMBOL, ORIGINAL, MAX_FRAME, classify, strict_json, _decode_raw, _subscription,
)
from scripts.verify.acceptance_snapshot import RESIDENTS, PROTECTED

TZ = timezone(timedelta(hours=8))
GIB = 1024**3
RESERVE = 5 * GIB
MORNING_PREFLIGHT_SECONDS = 30 * 60
ROOT = Path(__file__).resolve().parents[2]
SNAPSHOT_SOURCE = Path(__file__).with_name('acceptance_snapshot.py')
REMOTE = ("/opt/data-platform/venv-realtime-core/bin/python - <<'PY'\n"
          + SNAPSHOT_SOURCE.read_text(encoding='utf-8') + '\nPY')

def utc():
    return datetime.now(timezone.utc).isoformat()

class BudgetStop(Exception):
    pass

class Sink:
    """Synchronous single locked writer; no unbounded application queue.

Each receiver can hold one <=2MiB wire frame; WS max_queue=4 bounds the
protocol-frame receive buffer per connection. JSON serialization is also
serialized under this lock. No frame is intentionally sampled or discarded.
"""
    def __init__(self, out, *, limit=4*GIB, shard_limit=64*1024**2, shard_seconds=300,
                 reserve=RESERVE, disk=shutil.disk_usage, clock=time.monotonic,
                 flush_bytes=256*1024, flush_seconds=.25):
        self.out=out; self.limit=limit; self.shard_limit=shard_limit
        self.shard_seconds=shard_seconds; self.reserve=reserve; self.disk=disk; self.clock=clock
        self.lock=threading.RLock(); self.total=0; self.frames=0; self.lost=0
        self.handle=None; self.shard=0; self.counts=Counter(); self.first={}; self.last={}
        self.digest=None; self.encoder=None; self.shard_bytes=0; self.logical_bytes=0; self.born=0
        self.flush_bytes=flush_bytes; self.flush_seconds=flush_seconds
        self.pending_bytes=0; self.pending_bound=0; self.last_flush=clock(); self.closed=False
        self.pending_frames=0; self.shard_frames=0; self.shard_accounted_lost=0
        self.metrics=Counter(); self.control_bytes=0

    def _account_shard_loss(self, frames):
        """Increase the lower bound once for frames whose persistence failed."""
        frames=max(0,min(int(frames),self.shard_frames))
        if frames>self.shard_accounted_lost:
            self.lost+=frames-self.shard_accounted_lost
            self.shard_accounted_lost=frames

    def _append_encoded(self, encoded, *, reserve_trailer=True):
        if not encoded:
            return
        trailer_reserve=16 if reserve_trailer else 0
        if (self.total+len(encoded)+trailer_reserve>self.limit-1024**2 or
                self.shard_bytes+len(encoded)+trailer_reserve>self.shard_limit):
            raise BudgetStop('exact_evidence_budget')
        self.handle.write(encoded); self.digest.update(encoded)
        self.shard_bytes+=len(encoded); self.total+=len(encoded)

    def flush(self):
        """Visibility flush; durability is established only on shard close/fsync."""
        with self.lock:
            if self.handle and self.pending_bound:
                try:
                    self._append_encoded(self.encoder.flush(zlib.Z_SYNC_FLUSH))
                    self.handle.flush()
                except Exception:
                    self._account_shard_loss(self.pending_frames)
                    raise
                self.pending_bytes=0; self.pending_bound=0; self.pending_frames=0
                self.last_flush=self.clock(); self.metrics['flushes']+=1

    def add_count(self,key):
        with self.lock: self.counts[key]+=1

    def state(self):
        with self.lock:
            return dict(frames=self.frames,bytes=self.total,counts=dict(self.counts),
                        first=dict(self.first),last=dict(self.last),
                        unpersisted_frames_lower_bound=self.lost,
                        pending_logical_bytes=self.pending_bytes,
                        pending_frames=self.pending_frames,metrics=dict(self.metrics))

    def close(self):
        with self.lock:
            # Seal against late receiver writes even if fsync subsequently fails.
            self.closed=True
            self.finish_shard()

    def finish_shard(self):
        if self.handle:
            try:
                trailer=self.encoder.flush(zlib.Z_FINISH)
                self._append_encoded(trailer,reserve_trailer=False)
                self.handle.flush(); os.fsync(self.handle.fileno()); self.handle.close()
            except Exception:
                self._account_shard_loss(self.shard_frames)
                raise
            row=dict(shard=self.shard,bytes=self.shard_bytes,logical_bytes=self.logical_bytes,
                     compression='gzip',sha256=self.digest.hexdigest(),closed_at=utc())
            encoded=(json.dumps(row)+'\n').encode()
            if self.control_bytes+len(encoded)>512*1024:
                raise BudgetStop('manifest_budget')
            with (self.out/'manifest.jsonl').open('ab') as f:
                f.write(encoded); f.flush(); os.fsync(f.fileno())
            self.control_bytes+=len(encoded)
            self.handle=None
            self.encoder=None
            self.pending_bytes=0
            self.pending_bound=0
            self.pending_frames=0
            self.shard_frames=0
            self.shard_accounted_lost=0

    def write(self, kind, **fields):
        with self.lock:
            if self.closed: raise BudgetStop('sink_closed')
            row=dict(kind=kind,at=utc(),monotonic_ns=time.monotonic_ns(),**fields)
            target_shard=self.shard if self.handle else self.shard+1
            offset=self.logical_bytes if self.handle else 0
            compressed_offset=self.shard_bytes if self.handle else 0
            row.update(capture_shard=target_shard,byte_offset=offset,
                       compressed_offset=compressed_offset)
            data=(json.dumps(row,separators=(',',':'))+'\n').encode()
            # This deliberately over-reserves bytes already emitted by compress().
            # The conservative bound prevents buffered compression from bypassing
            # session, shard, or free-disk budgets between visibility flushes.
            compressed_bound=len(data)+(len(data)>>4)+256
            if self.handle and (self.shard_bytes+self.pending_bound+compressed_bound>self.shard_limit or
                                self.clock()-self.born>=self.shard_seconds):
                self.finish_shard(); target_shard=self.shard+1; offset=0; compressed_offset=0
                row.update(capture_shard=target_shard,byte_offset=offset,
                           compressed_offset=compressed_offset)
                data=(json.dumps(row,separators=(',',':'))+'\n').encode()
                compressed_bound=len(data)+(len(data)>>4)+256
            # 1MiB reserved for manifests, state, and terminal error evidence.
            if (self.total+self.pending_bound+compressed_bound>self.limit-1024**2 or
                    compressed_bound>self.shard_limit):
                raise BudgetStop('session_budget')
            if self.disk(self.out).free < self.reserve+self.pending_bound+compressed_bound:
                raise BudgetStop('disk_reserve')
            if not self.handle:
                self.shard+=1; self.handle=(self.out/f'capture-{self.shard:04d}.jsonl.gz').open('xb')
                self.digest=hashlib.sha256(); self.encoder=zlib.compressobj(1,zlib.DEFLATED,31)
                self.shard_bytes=0; self.logical_bytes=0; self.born=self.clock()
                self.pending_frames=0; self.shard_frames=0; self.shard_accounted_lost=0
                self.last_flush=self.born
            is_frame=kind=='frame'
            if is_frame:
                self.pending_frames+=1; self.shard_frames+=1
            try:
                self._append_encoded(self.encoder.compress(data))
            except Exception:
                if is_frame: self._account_shard_loss(self.pending_frames)
                raise
            self.pending_bytes+=len(data); self.pending_bound+=compressed_bound
            if self.pending_bytes>=self.flush_bytes or self.clock()-self.last_flush>=self.flush_seconds:
                self.flush()
            self.logical_bytes+=len(data)
            self.counts[kind]+=1
            return self.shard,offset

    def frame(self, route, wire, received, mono):
        raw=wire if isinstance(wire,bytes) else wire.encode()
        record_started=time.monotonic_ns()
        if len(raw)>MAX_FRAME:
            with self.lock: self.lost+=1
            raise BudgetStop('frame_size')
        digest=hashlib.sha256(raw).hexdigest()
        encoded=base64.b64encode(raw).decode()
        lock_started=time.monotonic_ns()
        with self.lock:
            lost_before=self.lost
            try:
                self.metrics['max_lock_wait_ns']=max(
                    self.metrics['max_lock_wait_ns'],time.monotonic_ns()-lock_started)
                position=self.write('frame',route=route,index=self.frames+1,
                    recv_wall_ns=received,recv_monotonic_ns=mono,
                    wire_type='binary' if isinstance(wire,bytes) else 'text',
                    wire_length=len(raw),sha256=digest,frame_b64=encoded)
                self.frames+=1; self.first.setdefault(route,received); self.last[route]=received
                self.metrics['max_frame_record_ns']=max(
                    self.metrics['max_frame_record_ns'],time.monotonic_ns()-record_started)
                return position
            except Exception:
                if self.lost==lost_before: self.lost+=1
                raise

    def rotate_idle(self):
        with self.lock:
            if self.handle and self.clock()-self.born>=self.shard_seconds:
                self.finish_shard()
            elif self.handle and self.clock()-self.last_flush>=self.flush_seconds:
                self.flush()

def snapshot(helper):
    result=subprocess.run([sys.executable,str(helper),'--sudo','--command',REMOTE,'--timeout','35'],
                          capture_output=True,timeout=50)
    if result.returncode or len(result.stdout)>3*1024**2:
        raise RuntimeError('readonly_snapshot_failed')
    outer=json.loads(result.stdout)
    return json.loads(outer['stdout'])

def inventory_gate(value):
    if set(value['states']) != set(RESIDENTS):
        raise BudgetStop('resident_inventory')
    if len(value['protected']) != len(PROTECTED) or set(value['protected']) != set(PROTECTED):
        raise BudgetStop('protected_inventory')


def current_profile_gate(value, profile):
    declared=value.get('formal',{}).get('component_release_profile',{})
    if (declared.get('profile_id')!=profile['component_profile_id']
            or declared.get('components')!=profile['components']):
        raise BudgetStop('component_profile_mismatch')
    actual={}
    for unit,state in value['states'].items():
        release=state.get('release')
        if not isinstance(release,str) or not re.fullmatch(r'[0-9a-f]{40}',release):
            matches=re.findall(r'/opt/data-platform/releases/([0-9a-f]{40})(?:/|$)',state.get('pythonpath') or '')
            release=matches[0] if len(set(matches))==1 else None
        actual[unit]=release
    if actual!=profile['components']:
        raise BudgetStop('component_release_mismatch')
    if value.get('subscriptions')!=profile['subscriptions']:
        raise BudgetStop('subscription_scope_changed')


def gates(value, day, baseline=None, *, profile=None):
    now=datetime.fromisoformat(value['server_time'])
    if now.date().isoformat()!=day or abs(time.time()-now.timestamp())>90:
        raise BudgetStop('server_clock')
    c=value['calendar']
    from realtime.streaming.trading_calendar import _canonical_bytes
    document=dict(c); expected=document.pop('manifest_sha256')
    if hashlib.sha256(_canonical_bytes(document)).hexdigest()!=expected:
        raise BudgetStop('calendar_hash')
    if (not c.get('approval_ref') or c['market_key']!='CN_A' or c['timezone_name']!='Asia/Shanghai'
        or not c['valid_from']<=day<=c['valid_through'] or day in c['closed_dates'] or now.weekday()>4):
        raise BudgetStop('calendar_closed_or_unapproved')
    if value['pressure_policy']!='disabled-production' or value['monitor_timer']!='active':
        raise BudgetStop('formal_monitor_or_pressure_policy')
    if value['held_deploy_locks']:
        raise BudgetStop('deployment_in_progress')
    inventory_gate(value)
    if not value.get('boot_id'):
        raise BudgetStop('protected_inventory_or_boot_id')
    if baseline and (value['boot_id']!=baseline['boot_id'] or set(value['protected'])!=set(baseline['protected'])):
        raise BudgetStop('protected_generation_changed')
    formal=value['formal']; checks=formal['checks']
    expected=profile['expected_subscription_count'] if profile else 32
    if formal.get('observed',{}).get('active_subscriptions')!=expected:
        raise BudgetStop('source_subscription_count')
    if profile:
        current_profile_gate(value,profile)
        if value.get('health',{}).get('ready') is not True:
            raise BudgetStop('http_health_not_ready')
        for unit,state in value['states'].items():
            if state['ActiveState']!='active' or int(state['MainPID'])<=0:
                raise BudgetStop('resident_service_inactive')
            if baseline and state!=baseline['states'][unit]:
                raise BudgetStop('resident_generation_changed')
    observed=datetime.fromisoformat(formal['observed_at_utc'].replace('Z','+00:00')).timestamp()
    # Installed timer verified 2026-10-14: OnUnitActiveUSec=5min,
    # AccuracyUSec=5s. Allow one scheduled interval plus 60s execution margin.
    if time.time()-observed>360 or observed>time.time()+30:
        raise BudgetStop('formal_monitor_stale')
    for name in ('slice_memory_bounded','qmt_datacenter_memory_bounded','wal_disk_free',
                 'no_callback_overflow','no_live_publish_drop','source_subscribed'):
        if checks.get(name) is not True:
            raise BudgetStop('platform_safety_'+name)
    for unit in value['protected']:
        state=value['states'][unit]
        if state['ActiveState']!='active' or int(state['MainPID'])<=0:
            raise BudgetStop('protected_service_inactive')
        if baseline and state!=baseline['states'][unit]:
            raise BudgetStop('protected_generation_changed')

class Observer:
    def __init__(self,sink,end,stop_path,connector=None,*,max_connections=4,symbol=SYMBOL):
        if type(max_connections) is not int or not 1<=max_connections<=4:
            raise ValueError('connection_budget')
        self.sink=sink; self.end=end; self.deadline=time.monotonic()+max(0,end-time.time())
        self.stop_path=stop_path; self.stop=threading.Event(); self.reason='window_end'
        self.connector=connector; self.errors=Counter()
        self.symbol=symbol
        self._state_lock=threading.Lock()
        self.connection_slots=threading.BoundedSemaphore(max_connections)

    def remaining(self):
        return min(self.end-time.time(),self.deadline-time.monotonic())

    def active(self):
        return not self.stop.is_set() and self.remaining()>0 and not self.stop_path.exists()

    def halt(self,reason):
        with self._state_lock:
            if not self.stop.is_set(): self.reason=reason
            self.stop.set()

    def wait(self,seconds):
        until=time.monotonic()+seconds
        while self.active() and time.monotonic()<until:
            self.stop.wait(min(.25,max(0,until-time.monotonic())))

    def connection(self,route,expected,seconds=None):
        if not self.connection_slots.acquire(blocking=False):
            self.halt('connection_budget'); raise BudgetStop('connection_budget')
        try:
            return self._connection(route,expected,seconds)
        finally:
            self.connection_slots.release()

    def _connection(self,route,expected,seconds=None):
        from websockets.sync.client import connect
        first=True; until=min(self.deadline,time.monotonic()+seconds) if seconds else self.deadline
        url=BASE+route+(f'?symbols={self.symbol}' if route in dict(ORIGINAL) else '')
        if not self.active(): return
        with (self.connector or connect)(url,proxy=None,open_timeout=min(3,self.remaining()),
                  close_timeout=.5,max_size=MAX_FRAME,max_queue=4,ping_interval=None) as ws:
            if not self.active(): return
            self.sink.write('connected',route=route)
            if route not in dict(ORIGINAL):
                ws.send(json.dumps(_subscription(route.rsplit('/',1)[-1],[self.symbol])))
            first_deadline=time.monotonic()+5
            while self.active() and time.monotonic()<until:
                try:
                    wire=ws.recv(timeout=max(.001,min(.5,self.remaining(),until-time.monotonic())))
                except TimeoutError:
                    if first and time.monotonic()>first_deadline: raise
                    continue
                received=time.time_ns(); mono=time.monotonic_ns()
                # An already received frame belongs to the evidence even when
                # another thread/STOP crossed the deadline during ws.recv().
                position=self.sink.frame(route,wire,received,mono)
                try:
                    if isinstance(wire,bytes) and route!='/ws/raw':
                        raise ValueError('binary_on_non_raw_route')
                    event=_decode_raw(wire) if isinstance(wire,bytes) else strict_json(wire)
                    if isinstance(event,dict):
                        event_kind=event.get('event_type',event.get('type'))
                        payload=event.get('payload')
                        reason=payload.get('reason') if isinstance(payload,dict) else None
                        if event_kind in ('control.resync_required','control.rejected','control.subscription_ended',
                                          'transport_degraded','raw.gap','bar.gap'):
                            stop_reason=('server_pressure_'+reason if reason in
                                ('consumer_queue_full','output_rate_quota_exceeded') else 'server_gap_or_degradation')
                            # Trigger before any diagnostic write or subsequent recv.
                            self.halt(stop_reason)
                            self.sink.write('safety_stop',route=route,frame_position=position,
                                            reason=stop_reason)
                            raise ValueError('explicit_gap_or_degradation')
                    kind,category=classify(route,expected,event,first=first)
                    self.sink.add_count(f'{route}:{category}:{kind}')
                except Exception as exc:
                    with self._state_lock: self.errors[route]+=1
                    self.halt('contract_or_decode_failure')
                    self.sink.write('contract_or_gap_evidence',route=route,frame_position=position,
                                    error_type=type(exc).__name__)
                    break
                first=False
            if first and not self.stop.is_set(): raise TimeoutError('first_frame_missing')
            self.sink.write('disconnected',route=route,reason='planned_probe_end' if seconds else self.reason)

    def worker(self,route,expected):
        for attempt in range(4):
            if not self.active(): return
            try:
                self.connection(route,expected); return
            except (BudgetStop,OSError) as exc:
                self.halt(str(exc) if isinstance(exc,BudgetStop) else 'evidence_or_transport_oserror'); return
            except Exception as exc:
                try:
                    self.sink.write('coverage_gap',route=route,attempt=attempt,error_type=type(exc).__name__)
                except Exception:
                    self.halt('evidence_write_failed'); return
                if not self.active(): return
                if attempt==3:
                    self.halt('reconnect_budget_exhausted'); return
                self.wait(10*(attempt+1))

    def originals(self):
        while self.active():
            for route,expected in ORIGINAL:
                if not self.active(): return
                try:
                    self.connection(route,expected,seconds=6)
                except Exception as exc:
                    try: self.sink.write('original_probe_failure',route=route,error_type=type(exc).__name__)
                    finally: self.halt('original_probe_failure')
                    return
            self.wait(300)

def finish_run(observer, threads, metadata, output, *, join_seconds=5):
    """One total join deadline. An unsealed/live-writer run can never pass."""
    observer.stop.set()
    deadline=time.monotonic()+join_seconds
    for thread in threads:
        thread.join(max(0,deadline-time.monotonic()))
    alive=sum(thread.is_alive() for thread in threads)
    close_error=None
    if alive:
        # Do not acquire a potentially wedged writer lock, or race its close.
        state=dict(frames=None,bytes=None,unpersisted_frames_lower_bound=None)
        close_error='receiver_shutdown_timeout'
    else:
        try: observer.sink.close()
        except Exception as exc: close_error=type(exc).__name__
        state=observer.sink.state()
    failed=(observer.reason not in ('window_end','postclose_checks_finished') or bool(close_error)
            or bool(state['unpersisted_frames_lower_bound']) or bool(observer.errors)
            or bool(state.get('counts',{}).get('coverage_gap')))
    final=dict(metadata,ended_at=utc(),stop_reason=observer.reason,**state,
               errors=dict(observer.errors),threads_still_alive=alive,close_error_type=close_error,
               evidence_sealed=not bool(close_error),execution_status='FAIL' if failed else 'PASS',
               coverage_complete=False,market_correctness='UNVERIFIED')
    encoded=json.dumps(final,indent=2).encode('utf-8')
    if len(encoded)>128*1024: raise BudgetStop('final_report_budget')
    (output/'final.json').write_bytes(encoded)
    return final

def validate_profile(path, day, plan, *, now=None):
    """Local-only operator profile; provenance is recorded, not a fake signature."""
    if path is None: raise BudgetStop('approval_profile_required')
    if path.stat().st_size>64*1024: raise BudgetStop('profile_size')
    p=strict_json(path.read_bytes())
    if not isinstance(p,dict) or p.get('schema') not in ('acceptance_g00.v1','acceptance_g00.v3'):
        raise BudgetStop('profile_schema')
    if p.get('trade_date')!=day or p.get('plan')!=plan or not p.get('approval_reference'):
        raise BudgetStop('approval_scope')
    if (p.get('timezone')!='Asia/Shanghai' or
            (p['schema']=='acceptance_g00.v1' and p.get('symbol')!=SYMBOL)):
        raise BudgetStop('profile_target')
    if p['schema']=='acceptance_g00.v3':
        scope=p.get('subscriptions',{})
        if (set(scope)!= {'l1','l2'} or any(not isinstance(v,list) or not v
                or len(v)!=len(set(v)) or any(not isinstance(s,str) or not re.fullmatch(
                    r'[0-9]{6}\.(SH|SZ|BJ)',s) for s in v) for v in scope.values())):
            raise BudgetStop('profile_subscription_scope')
        if p.get('symbol') not in scope['l1'] or p.get('symbol') not in scope['l2']:
            raise BudgetStop('profile_target')
        if p.get('expected_subscription_count')!=len(scope['l1'])+3*len(scope['l2']):
            raise BudgetStop('source_subscription_count')
        components=p.get('components')
        if (not p.get('component_profile_id') or not isinstance(components,dict)
                or set(components)!=set(RESIDENTS) or any(not isinstance(v,str)
                    or not re.fullmatch(r'[0-9a-f]{40}',v) for v in components.values())):
            raise BudgetStop('profile_components')
    start=datetime.fromisoformat(p['start']); end=datetime.fromisoformat(p['end'])
    if (start.utcoffset()!=timedelta(hours=8) or end.utcoffset()!=timedelta(hours=8)
            or start.date().isoformat()!=day or end.date().isoformat()!=day or start>=end):
        raise BudgetStop('profile_window')
    instant=time.time() if now is None else now
    # Morning and full-day observers must already own their single-instance
    # lock and finish read-only gates before 09:15, but they must not open
    # market WS connections until the approved start (main() waits below).
    # Keep this preparation interval narrow and do not extend afternoon runs.
    not_before = start.timestamp() - (MORNING_PREFLIGHT_SECONDS
                                      if plan in ('morning','full-day') else 0)
    if not not_before<=instant<end.timestamp(): raise BudgetStop('outside_approved_window')
    limits=p['limits']
    for key in ('max_connections','max_bytes','min_free_bytes','max_wall_seconds'):
        if type(limits.get(key)) is not int or limits[key]<=0: raise BudgetStop('profile_limits')
    if limits['max_connections']>4 or limits['max_bytes']>4*GIB or limits['min_free_bytes']<RESERVE:
        raise BudgetStop('profile_limits')
    if plan=='postclose-g00':
        if (start.hour<15 or start.hour==15 and start.minute<5 or limits['max_connections']!=1
                or limits['max_bytes']>64*1024**2 or limits['max_wall_seconds']>120):
            raise BudgetStop('postclose_scope')
    elif plan in ('morning','afternoon','full-day'):
        if plan=='morning':
            if (start.strftime('%H:%M:%S')!='09:15:00' or end.strftime('%H:%M:%S')!='11:30:00'
                    or limits['max_wall_seconds']>8100): raise BudgetStop('morning_scope')
        elif plan=='afternoon':
            if (start.strftime('%H:%M:%S')<'13:00:00' or end.strftime('%H:%M:%S')!='15:00:00'
                    or end.microsecond or limits['max_wall_seconds']>7200):
                raise BudgetStop('afternoon_scope')
        elif (start.strftime('%H:%M:%S')!='09:15:00' or end.strftime('%H:%M:%S')!='15:30:00'
                or end.microsecond or limits['max_wall_seconds']>22500):
            raise BudgetStop('full_day_scope')
        rate=p.get('forecast_persisted_bytes_per_second')
        if type(rate) not in (int,float) or rate<=0 or not p.get('forecast_evidence'):
            raise BudgetStop('capacity_forecast_required')
        seconds=(end-start).total_seconds()
        if rate*seconds*1.25+1024**2>limits['max_bytes']: raise BudgetStop('capacity_forecast_exceeds_budget')
    else: raise BudgetStop('unknown_plan')
    return p

def bounded_window_end(start, approved_end, max_wall_seconds):
    """Bound the approved session itself, excluding any preflight lead time."""
    return min(approved_end, start + max_wall_seconds)

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--execute',action='store_true'); p.add_argument('--date',required=True)
    p.add_argument('--plan',choices=('morning','afternoon','full-day'),default='morning')
    p.add_argument('--output',type=Path,required=True); p.add_argument('--helper',type=Path,required=True)
    p.add_argument('--profile',type=Path,help='Required for execute; local approved limits/window and capacity forecast')
    p.add_argument('--lock',type=Path,required=True); args=p.parse_args(argv)
    windows={
        'morning':('09:15:00','11:30:00'),
        'afternoon':('13:00:00','15:00:00'),
        'full-day':('09:15:00','15:30:00'),
    }
    start_time,end_time=windows[args.plan]
    start=datetime.fromisoformat(args.date+'T'+start_time+'+08:00').timestamp()
    end=datetime.fromisoformat(args.date+'T'+end_time+'+08:00').timestamp()
    if not args.execute:
        print(json.dumps(dict(mode='DRY_RUN_NO_NETWORK',start=start,end=end,max_connections=4,
                             max_bytes=4*GIB,reserve=RESERVE))); return 0
    if datetime.now(TZ).date().isoformat()!=args.date or time.time()>=end:
        raise RuntimeError('outside_approved_date_or_window')
    profile=validate_profile(args.profile,args.date,args.plan)
    if profile['schema']!='acceptance_g00.v3':
        raise BudgetStop('current_version_profile_required')
    control=Path(profile['control_root']).resolve()
    if not (control/'.git').exists() or args.lock.resolve()!=(control/'artifacts/acceptance-production-consumer.lock').resolve():
        raise BudgetStop('wrong_shared_lock')
    if args.output.resolve().parent!=(control/'artifacts').resolve():
        raise BudgetStop('output_scope')
    if args.plan=='afternoon' and not args.output.name.startswith('acceptance-afternoon-'):
        raise BudgetStop('output_scope')
    if args.plan=='full-day' and not args.output.name.startswith('acceptance-full-day-'):
        raise BudgetStop('output_scope')
    limits=profile['limits']
    if limits['max_connections']!=4: raise BudgetStop('session_requires_four_slots')
    start=datetime.fromisoformat(profile['start']).timestamp()
    end=bounded_window_end(start,end,limits['max_wall_seconds'])
    import msvcrt
    args.lock.parent.mkdir(parents=True,exist_ok=True)
    with args.lock.open('a+b') as lock:
        lock.seek(0,2)
        if not lock.tell(): lock.write(b'0'); lock.flush()
        lock.seek(0); msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        args.output.mkdir(parents=True,exist_ok=False)
        # whoami emits the Windows ANSI codepage even when PYTHONUTF8=1.
        sid=subprocess.check_output(['whoami','/user','/fo','csv','/nh']).decode('mbcs').strip().split(',')[-1].strip('"')
        subprocess.run(['icacls',str(args.output),'/inheritance:r','/grant:r',f'*{sid}:(OI)(CI)F',
                        '*S-1-5-18:(OI)(CI)F'],check=True,capture_output=True)
        sink=Sink(args.output,limit=limits['max_bytes'],reserve=limits['min_free_bytes'])
        observer=Observer(sink,end,args.output/'STOP',symbol=profile['symbol'])
        metadata=dict(pid=os.getpid(),started_at=utc(),requested_start=start,scheduled_end=end,
            run_id=args.output.name,plan=args.plan,script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            helper_sha256=hashlib.sha256(args.helper.read_bytes()).hexdigest(),python=sys.executable,
            argv=sys.argv,source_root=str(ROOT),coverage_complete=False,market_correctness='UNVERIFIED',
            source_commit=profile.get('collector_commit'),symbol=profile['symbol'],
            missing_independent_material=['L2_initial_state','unit_contract','external_bar_CSV'])
        metadata['profile_sha256']=hashlib.sha256(args.profile.read_bytes()).hexdigest()
        metadata['snapshot_sha256']=hashlib.sha256(SNAPSHOT_SOURCE.read_bytes()).hexdigest()
        (args.output/'started.json').write_text(json.dumps(metadata,indent=2),encoding='utf-8')
        threads=[]; baseline=None; last_snapshot=None
        try:
            baseline=snapshot(args.helper); sink.write('production_snapshot',snapshot=baseline)
            gates(baseline,args.date,profile=profile)
            metadata['production_component_releases']=profile['components']
            metadata['component_profile_id']=profile['component_profile_id']
            (args.output/'started.json').write_text(json.dumps(metadata,indent=2),encoding='utf-8')
            sink.flush()
            (args.output/'status.json').write_text(json.dumps(dict(
                at=utc(),pid=os.getpid(),state=('ARMED_WAITING_FOR_0915'
                    if args.plan in ('morning','full-day') else 'PREFLIGHT_PASSED'),**sink.state(),
                symbol=profile['symbol'],scheduled_start=start,scheduled_end=end)),encoding='utf-8')
            if time.time()>start: sink.write('initial_coverage_gap',from_wall=start,to_wall=time.time())
            observer.wait(max(0,start-time.time()))
            if observer.active():
                current=snapshot(args.helper);sink.write('production_snapshot',snapshot=current)
                gates(current,args.date,baseline,profile=profile)
            for stream in ('raw','l2-book','bars'):
                thread=threading.Thread(target=observer.worker,args=('/ws/'+stream,'control.subscribed'),daemon=True)
                threads.append(thread); thread.start()
            thread=threading.Thread(target=observer.originals,daemon=True); threads.append(thread); thread.start()
            next_snapshot=time.monotonic()+300
            while observer.active():
                sink.rotate_idle()
                if time.monotonic()>=next_snapshot and observer.remaining()>55:
                    last_snapshot=snapshot(args.helper)
                    sink.write('production_snapshot',snapshot=last_snapshot); gates(last_snapshot,args.date,baseline,profile=profile)
                    next_snapshot=time.monotonic()+300
                status=dict(at=utc(),pid=os.getpid(),**sink.state(),errors=dict(observer.errors),
                    remaining_seconds=observer.remaining(),stop_reason=observer.reason)
                temp=args.output/'status.tmp'; temp.write_text(json.dumps(status),encoding='utf-8')
                temp.replace(args.output/'status.json'); observer.wait(2)
            if observer.stop_path.exists(): observer.halt('operator_stop_file')
        except Exception as exc:
            observer.halt('preflight_or_runtime_'+type(exc).__name__)
            try: sink.write('monitor_failure',error_type=type(exc).__name__,reason=str(exc) if isinstance(exc,BudgetStop) else None)
            except Exception: pass
        finally:
            final=finish_run(observer,threads,metadata,args.output)
        return 0 if final['execution_status']=='PASS' else 2

if __name__=='__main__':
    raise SystemExit(main())
