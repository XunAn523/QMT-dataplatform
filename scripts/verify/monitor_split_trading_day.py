"""Read-only split-contract observer; one local run, no SDK/restarts/deployment."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import threading
import time

from scripts.verify.monitor_acceptance_window import Sink, Observer, BudgetStop, finish_run, utc

TZ = timezone(timedelta(hours=8))
GIB = 1024**3
ROUTES = ('/ws/quote', '/ws/l2-book', '/ws/bars')
ORIGINALS = ('/ws/quote', '/ws/poller/l2/quote', '/ws/poller/l2/order', '/ws/poller/l2/transaction')
SNAPSHOT = Path(__file__).with_name('split_acceptance_snapshot.py')


class SnapshotFailure(BudgetStop):
    def __init__(self, reason, **diagnostics):
        super().__init__(reason)
        self.diagnostics = diagnostics


def safe_stderr(value):
    value = value.decode('utf8', 'replace') if isinstance(value, bytes) else str(value or '')
    return re.sub(r'(?i)((?:password|token|secret|authorization)\s*[=:]\s*)\S+', r'\1[REDACTED]', value[-4096:])


def stamp(day, clock):
    return datetime.fromisoformat(day + 'T' + clock + '+08:00').timestamp()


def validate_profile(profile):
    if profile.get('plan','day') not in ('day','afternoon'):
        raise ValueError('approved day or afternoon capture window required')
    if (profile.get('schema') != 'split-market-acceptance.v1' or profile.get('timezone') != 'Asia/Shanghai'
            or not re.fullmatch('[0-9a-f]{40}', profile.get('production_commit', ''))
            or not re.fullmatch('[0-9a-f]{64}', profile.get('runtime_config_sha256', ''))):
        raise ValueError('invalid split observer profile')
    day = profile['trade_date']
    if datetime.fromisoformat(day).date().isoformat() != day:
        raise ValueError('invalid trade date')
    if not profile.get('approval_reference') or not re.fullmatch('[0-9a-f]{64}', profile.get('calendar_sha256', '')):
        raise ValueError('missing approval/calendar evidence')
    for lane in ('l1', 'l2'):
        symbols = profile['subscriptions'][lane]
        if (not isinstance(symbols, list) or not 1 <= len(symbols) <= 100 or len(set(symbols)) != len(symbols)
                or any(not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', value) for value in symbols)):
            raise ValueError('invalid observation symbols')
    if len(profile['subscriptions']['l2']) != 15 or profile['probe_symbol'] not in profile['subscriptions']['l2']:
        raise ValueError('phase-one approved scope')
    expected_count=44 if profile.get('gateway_layout')=='four-public-gateways.v1' else 40
    if profile.get('deployment_mode') == 'HOT_ONLY':
        from realtime.deployment.cold_retirement import ACTIVE_UNITS
        expected_count = len(ACTIVE_UNITS)
        if set(profile['components']) != ACTIVE_UNITS:
            raise ValueError('exact hot-only component map required')
    if len(profile['components']) != expected_count or any(not re.fullmatch('[0-9a-f]{40}', value) for value in profile['components'].values()):
        raise ValueError('complete 37 retained plus 3 split component map required')
    if expected_count==44 or profile.get('deployment_mode') == 'HOT_ONLY':
        from realtime.gateway_layout import UNITS
        if not set(UNITS.values())<=set(profile['components']):raise ValueError('four gateway component map required')
    if profile['limits'] != dict(max_connections=4, max_bytes=4*GIB, min_free_bytes=5*GIB,
                                 shard_bytes=64*1024**2, shard_seconds=300, reconnects=3):
        raise ValueError('observer budget differs from approved profile')
    return profile


def actual_release(state):
    matches = set(re.findall(r'/opt/data-platform/releases/([0-9a-f]{40})(?=/|:|$)', state.get('pythonpath') or ''))
    if re.fullmatch('[0-9a-f]{40}', state.get('release') or ''):
        return state['release'] if not matches or matches=={state['release']} else None
    return matches.pop() if len(matches) == 1 else None


def safety_gate(value, profile, baseline=None, *, now=None):
    now = time.time() if now is None else now
    server = datetime.fromisoformat(value['server_time']).timestamp()
    if abs(server-now) > 90 or datetime.fromtimestamp(server, TZ).date().isoformat() != profile['trade_date']:
        raise BudgetStop('server_date_or_clock')
    cal = value['calendar']
    if (not cal.get('approval_ref') or not cal['valid_from'] <= profile['trade_date'] <= cal['valid_through']
            or profile['trade_date'] in cal['closed_dates'] or datetime.fromtimestamp(server,TZ).weekday()>4
            or value['calendar_file_sha256'] != profile['calendar_sha256']):
        raise BudgetStop('approved_trading_calendar')
    if value['held_deploy_locks'] or value['monitor_timer'] != 'active' or value['pressure_policy'] != 'disabled-production':
        raise BudgetStop('deployment_or_monitor_policy')
    states = {**value['states'], **value['split_states'],**value.get('public_gateway_states',{})}
    if set(states) != set(profile['components']): raise BudgetStop('component_inventory')
    for unit, state in states.items():
        if state['ActiveState'] != 'active' or int(state['MainPID']) <= 0 or actual_release(state) != profile['components'][unit]:
            raise BudgetStop('component_not_active_or_wrong_release')
        if not baseline and profile.get('deployed_generation'):
            approved=profile['deployed_generation'][unit]
            if any(state.get(key)!=approved.get(key) for key in ('MainPID','NRestarts','ExecMainStartTimestampMonotonic','unit_sha256')):
                raise BudgetStop('component_changed_since_deployment')
        if baseline:
            old = {**baseline['states'], **baseline['split_states'],**baseline.get('public_gateway_states',{})}[unit]
            if any(state.get(key) != old.get(key) for key in ('MainPID','NRestarts','ExecMainStartTimestampMonotonic','unit_sha256')):
                raise BudgetStop('component_generation_or_config_changed')
    if value['split_config_sha256'] != profile['runtime_config_sha256'] or value['subscriptions'] != profile['subscriptions']:
        raise BudgetStop('runtime_config_or_subscription_drift')
    formal = value['formal']
    observed = datetime.fromisoformat(formal['observed_at_utc'].replace('Z','+00:00')).timestamp()
    if not -30 <= now-observed <= 360: raise BudgetStop('formal_monitor_stale')
    disk_check = 'realtime_disk_free' if profile.get('deployment_mode') == 'HOT_ONLY' else 'wal_disk_free'
    for key in ('slice_memory_bounded','qmt_datacenter_memory_bounded',disk_check,
                'no_callback_overflow','no_live_publish_drop','source_subscribed'):
        if formal['checks'].get(key) is not True: raise BudgetStop('platform_safety_'+key)
    registered = formal['component_release_profile']['components']
    if registered != {unit: profile['components'][unit] for unit in value['states']}:
        raise BudgetStop('formal_release_registration')
    if baseline and value['boot_id'] != baseline['boot_id']: raise BudgetStop('server_reboot')
    sampled_server_time=datetime.fromisoformat(value['snapshot_completed_at']).timestamp() if value.get('snapshot_completed_at') else now
    if value.get('snapshot_completed_at') and not 0<=sampled_server_time-server<=55:
        raise BudgetStop('snapshot_duration_or_server_clock')
    for lane, status in value['split_status'].items():
        if not 0 <= sampled_server_time*10**9-status['sampled_at_utc_ns'] <= 5*10**9:
            raise BudgetStop('split_status_stale')
        if status.get('evidence_failed') or status.get('persistence_healthy') is False:
            raise BudgetStop('split_evidence_or_persistence_failure')
    if baseline:
        for unit, item in value['memory'].items():
            def counters(text): return dict((k,int(v)) for k,v in (line.split() for line in (text or '').splitlines()))
            current=counters(item['events']);previous=counters(baseline['memory'][unit]['events'])
            if any(current.get(k,0)>previous.get(k,0) for k in ('oom','oom_kill','oom_group_kill')):
                raise BudgetStop('new_memory_oom_event')


def category(route, event, day, scope, *, first=False,window_start_ns=None):
    kind = event.get('event_type', event.get('type'))
    if kind in ('control.resync_required','control.rejected','control.subscription_ended','raw.gap','bar.gap','transport_degraded'):
        raise BudgetStop('explicit_server_control_or_gap')
    if first and kind != 'control.subscribed': raise ValueError('split ACK missing')
    if kind == 'control.subscribed':
        if event.get('contract_revision') != 'split-realtime.v1': raise ValueError('wrong WS contract')
        return 'control', None
    if kind == 'heartbeat' or kind == 'unavailable': return kind, None
    expected = 'bar.final' if route == '/ws/bars' else 'l2.book' if route == '/ws/l2-book' else 'raw.latest'
    if kind != expected: raise ValueError('unexpected business event')
    payload = event.get('payload')
    if not isinstance(payload,dict) or payload.get('symbol') not in scope: raise ValueError('unexpected business symbol')
    symbol = payload['symbol']
    if route == '/ws/bars':
        when = payload['bar_label_ns']
        if payload.get('period') not in ('1m','5m','15m','30m','60m') or payload.get('final') is not True:
            raise ValueError('not a final approved Bar')
    else:
        when = payload.get('source_time_ns')
        if route == '/ws/l2-book' and (payload.get('quality') not in ('COMPLETE','PARTIAL')
                or any(not isinstance(payload.get(side),list) or len(payload[side])>10 for side in ('bids','asks'))):
            raise ValueError('invalid Book depth/quality')
        if route == '/ws/quote' and (payload.get('selected_source')!='L1' or payload.get('stale') is not None):
            raise ValueError('L1-only/null freshness contract')
    # The triggering event can be current while the Book state has no proved
    # timestamp yet. Neither that trigger nor the client clock dates the state.
    if when is None:
        return 'time_unverified_business', symbol
    if type(when) is not int or when <= 0:
        return 'invalid_time_business', symbol
    try:
        # Integer seconds avoid rounding the final nanosecond into tomorrow.
        observed_day = datetime.fromtimestamp(when//10**9,TZ).date().isoformat()
    except (OverflowError, OSError, ValueError):
        return 'invalid_time_business', symbol
    if observed_day < day:
        return 'historical_business', symbol
    if observed_day > day:
        return 'future_business', symbol
    if window_start_ns is not None and when<window_start_ns:
        return 'prior_window_business',symbol
    return 'business', symbol


def snapshot(helper, profile, timeout=55):
    source = SNAPSHOT.read_text(encoding='utf8') + '\nprint(json.dumps(collect(Path(' + repr('/opt/data-platform/releases/'+profile['production_commit']) + '))))\n'
    command = '/opt/data-platform/venv-realtime-core/bin/python -c ' + shlex.quote(source)
    try:
        result = subprocess.run([sys.executable,str(helper),'--sudo','--command',command,'--timeout','45'],
                                capture_output=True,timeout=timeout)
    except subprocess.TimeoutExpired as error:
        raise SnapshotFailure('readonly_snapshot_timeout', timeout_seconds=timeout,
                              stderr=safe_stderr(error.stderr)) from None
    if len(result.stdout)>4*1024**2: raise SnapshotFailure('readonly_snapshot_response_budget')
    try: wrapper = json.loads(result.stdout)
    except (ValueError, UnicodeError): wrapper = {}
    if result.returncode or wrapper.get('exit_code'):
        raise SnapshotFailure('readonly_snapshot_failed', helper_returncode=result.returncode,
            remote_exit_code=wrapper.get('exit_code'), stderr=safe_stderr(wrapper.get('stderr') or result.stderr))
    return json.loads(wrapper['stdout'])


class SplitObserver(Observer):
    capture_first=False
    def __init__(self, sink, end, stop_path, profile, connector=None):
        super().__init__(sink,end,stop_path,connector,symbol=profile['probe_symbol'])
        self.profile=profile;self.business_first={};self.business_last={};self._seen_bars={}

    def _connection(self, route, expected=None, seconds=None):
        from websockets.sync.client import connect
        finish=stamp(self.profile['trade_date'],'15:00:10')
        if time.time()>=finish:return
        lane='l2' if '/l2/' in route or route=='/ws/l2-book' else 'l1'
        scope=[self.symbol] if seconds else self.profile['subscriptions'][lane]
        from realtime.gateway_layout import observer_base_url
        url=observer_base_url(self.profile,route)+route+'?symbols='+','.join(scope)
        until=min(self.deadline,time.monotonic()+max(0,finish-time.time()))
        if seconds:until=min(until,time.monotonic()+seconds)
        with (self.connector or connect)(url,proxy=None,open_timeout=3,close_timeout=.5,
              max_size=2*1024**2,max_queue=4,ping_interval=None) as ws:
            self.sink.write('connected',route=route,symbols=scope)
            first=True;ack_deadline=time.monotonic()+5
            while self.active() and time.monotonic()<until:
                try:wire=ws.recv(timeout=max(.001,min(.5,until-time.monotonic())))
                except TimeoutError:
                    if first and time.monotonic()>ack_deadline:raise
                    continue
                received=time.time_ns()
                try:position=self.sink.frame(route,wire,received,time.monotonic_ns())
                except OSError as error:
                    raise BudgetStop('evidence_write_failed') from error
                try:
                    if not isinstance(wire,str):raise ValueError('unexpected binary split frame')
                    start_ns=(int(stamp(self.profile['trade_date'],'13:00:00')*10**9)
                              if self.profile.get('plan')=='afternoon' else None)
                    if self.capture_first and start_ns is None:
                        start_ns=int(stamp(self.profile['trade_date'],'09:15:00')*10**9)
                    value=json.loads(wire);kind,symbol=category(route,value,self.profile['trade_date'],scope,first=first,window_start_ns=start_ns)
                    self.sink.add_count(route+':'+kind)
                    if symbol and kind=='business':
                        key=route+'#'+symbol
                        with self._state_lock:
                            self.business_first.setdefault(key,received);self.business_last[key]=received
                            if route=='/ws/bars' and kind=='business':
                                bar=value['payload'];identity=(symbol,bar['period'])
                                if bar['bar_label_ns']<=self._seen_bars.get(identity,0):
                                    # Latest-cache replay on a reconnect is visible, never counted as a fresh Bar.
                                    self.sink.add_count(route+':replayed_or_nonadvancing_bar')
                                self._seen_bars[identity]=max(bar['bar_label_ns'],self._seen_bars.get(identity,0))
                except Exception as error:
                    self.sink.write('contract_failure',route=route,frame_position=position,
                        error_type=type(error).__name__,reason=safe_stderr(str(error)),capture_continues=self.capture_first)
                    with self._state_lock:self.errors[route]+=1
                    if not self.capture_first:
                        self.halt('split_contract_or_server_control_failure');return
                first=False
            if first and self.active() and time.time()<finish:raise TimeoutError('ACK not received')
            self.sink.write('disconnected',route=route,reason='planned_probe_end' if seconds else 'planned_market_capture_end')

    def originals(self):
        while self.active() and time.time()<stamp(self.profile['trade_date'],'15:00:10'):
            for route in ORIGINALS:
                if not self.active():return
                try:self.original_probe(route)
                except Exception as error:
                    self.halt(str(error) if isinstance(error,BudgetStop) else 'evidence_write_failed');return
            self.wait(300)

    def original_probe(self,route):
        """One serial slot, at most one 10-second-backoff retry after HTTP403.

        Every refusal remains evidence even if the same probe later succeeds.
        A successful handshake does not retrospectively validate the gap.
        """
        from scripts.verify.original_probe_diagnostics import refusal_context
        for attempt in range(2):
            if not self.active() or time.time()>=stamp(self.profile['trade_date'],'15:00:10'):return False
            try:
                self.connection(route,None,seconds=3)
            except BudgetStop:raise
            except Exception as error:
                with self._state_lock:self.errors[route]+=1
                context=refusal_context(error,self.profile,route,
                    health_reader=getattr(self,'probe_health_reader',None))
                self.sink.write('original_probe_failure',route=route,error_type=type(error).__name__,
                    reason=safe_stderr(str(error)),attempt=attempt,diagnostics=context,
                    other_routes_continue=self.capture_first)
                if context['http_status']==403 and attempt==0:
                    self.sink.write('original_probe_retry_scheduled',route=route,delay_seconds=10,
                        max_retries=1,reason='handshake_refusal; no_quota_or_authentication_change')
                    self.wait(10)
                    continue
                if not self.capture_first:self.halt('original_probe_failure')
                return False
            if attempt:
                self.sink.write('original_probe_recovered',route=route,attempt=attempt,
                    prior_failure_retained=True,coverage_gap_recovered=False)
            return True
        return False


class CaptureFirstObserver(SplitObserver):
    """Bounded receive-only testing: bad evidence cannot disable healthy routes."""
    capture_first=True

    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs)
        self.route_states={route:'WAITING' for route in ROUTES}

    def worker(self,route,expected):
        for attempt in range(4):
            if not self.active():return
            with self._state_lock:self.route_states[route]='RECEIVING_OR_CONNECTING'
            try:
                self.connection(route,expected)
                with self._state_lock:self.route_states[route]='PLANNED_CONNECTION_END'
                return
            except BudgetStop as error:
                self.halt(str(error));return  # actual local evidence/connection budget
            except Exception as error:
                with self._state_lock:self.errors[route]+=1
                try:
                    self.sink.write('coverage_gap',route=route,attempt=attempt,
                        error_type=type(error).__name__,reason=safe_stderr(str(error)),other_routes_continue=True)
                except Exception:
                    self.halt('evidence_write_failed');return
                if attempt==3:
                    with self._state_lock:self.route_states[route]='RECONNECT_BUDGET_EXHAUSTED'
                    self.sink.write('route_capture_exhausted',route=route,other_routes_continue=True)
                    return
                self.wait(10*(attempt+1))

    def originals(self):
        while self.active() and time.time()<stamp(self.profile['trade_date'],'15:00:10'):
            for route in ORIGINALS:
                if not self.active():return
                try:self.original_probe(route)
                except BudgetStop as error:self.halt(str(error));return
                except Exception as error:
                    self.halt('evidence_write_failed');return
            self.wait(300)


def capture_first_diagnostics(observer,profile,helper,sink,threads,status,metadata,*,snapshotter=None,pause=None,interval=300):
    """Open WS before SSH; all remote assessment results are observations only."""
    get_snapshot=snapshotter or snapshot;pause=pause or time.sleep
    baseline=None;next_snapshot=0;last=[];totals=Counter()
    sink.write('capture_first_started',gates_applied=False,
        planned_market_start=stamp(profile['trade_date'],'13:00:00' if profile.get('plan')=='afternoon' else '09:15:00'))
    requested=stamp(profile['trade_date'],'13:00:00' if profile.get('plan')=='afternoon' else '09:15:00')
    if time.time()>requested+1:sink.write('initial_coverage_gap',from_wall=requested,to_wall=time.time())
    for route in ROUTES:
        thread=threading.Thread(target=observer.worker,args=(route,None),daemon=True);threads.append(thread);thread.start()
    thread=threading.Thread(target=observer.originals,daemon=True);threads.append(thread);thread.start()
    status('CAPTURING_DATA_FIRST')
    while observer.active():
        if time.monotonic()>=next_snapshot:
            next_snapshot=time.monotonic()+interval
            try:
                value=get_snapshot(helper,profile,timeout=max(1,min(55,observer.remaining())))
            except Exception as error:
                last=['snapshot_failed:'+type(error).__name__]
                sink.write('diagnostic_snapshot_failure',error_type=type(error).__name__,
                    reason=safe_stderr(str(error)),diagnostics=getattr(error,'diagnostics',None),capture_continues=True)
            else:
                # Deliberately outside the remote-call exception handler: a
                # failed local evidence write is a real capture stop, not SSH.
                sink.write('production_snapshot',snapshot=value)
                try:
                    findings,former_stops=diagnostic_assessment(value,profile,baseline)
                    last=sorted(set(findings+former_stops))
                    if baseline is None:baseline=value
                except Exception as error:last=['assessment_failed:'+type(error).__name__]
            for finding in last:
                key=finding if finding in totals or len(totals)<128 else 'other_findings'
                totals[key]+=1
            sink.write('diagnostic_findings',findings=last,gates_applied=False,capture_continues=observer.active())
        sink.rotate_idle()
        with observer._state_lock:routes=dict(observer.route_states)
        metadata['diagnostics']=dict(mode='CAPTURE_FIRST_NO_PREFLIGHT',gates_applied=False,
            last_findings=last,findings_samples=dict(totals),route_states=routes,
            snapshot_interval_seconds=interval,acceptance_status='UNVERIFIED')
        exhausted=any(v=='RECONNECT_BUDGET_EXHAUSTED' for v in routes.values())
        status('CAPTURING_DATA_FIRST_WITH_ROUTE_GAPS' if exhausted else
               'OBSERVING_POSTCLOSE_DATA_FIRST' if time.time()>=stamp(profile['trade_date'],'15:00:10') else
               'CAPTURING_DATA_FIRST')
        pause(max(.001,min(2,observer.remaining())))
    if observer.stop_path.exists():observer.halt('operator_stop_file')


def diagnostic_assessment(value, profile, baseline=None, *, now=None):
    """Business failures are observations, not a reason to terminate monitoring.

    Load/protected-source conditions close only this task's sockets. This never
    changes a production policy, masks formal failures, or fabricates a PASS.
    """
    findings=[];socket_stops=[]
    try:safety_gate(value,profile,baseline,now=now)
    except Exception as error:findings.append(str(error) if isinstance(error,BudgetStop) else 'assessment_'+type(error).__name__)
    for key,result in value.get('formal',{}).get('checks',{}).items():
        if result is False:findings.append('formal:'+key)
    for lane,sample in value.get('split_status',{}).items():
        if sample.get('evidence_failed'):findings.append(lane+':evidence_failed')
        if sample.get('persistence_healthy') is False:findings.append(lane+':persistence_unhealthy')
    disk_check = 'realtime_disk_free' if profile.get('deployment_mode') == 'HOT_ONLY' else 'wal_disk_free'
    for key in ('slice_memory_bounded','qmt_datacenter_memory_bounded',disk_check,
                'no_callback_overflow','no_live_publish_drop'):
        if value.get('formal',{}).get('checks',{}).get(key) is False:socket_stops.append('pressure:'+key)
    if value.get('held_deploy_locks'):socket_stops.append('deployment_in_progress')
    if value.get('pressure_policy')!='disabled-production':socket_stops.append('pressure_policy_changed')
    states={**value.get('states',{}),**value.get('split_states',{})}
    reference=({**baseline['states'],**baseline['split_states']} if baseline else profile.get('deployed_generation',{}))
    for unit,old in reference.items():
        protected=(unit.startswith('data-platform-original-') or unit in {
            'data-platform-realtime-qmt-source.service','data-platform-realtime-qmt-datacenter.service',
            'data-platform-realtime-raw-worker.service'})
        if protected and (unit not in states or states[unit].get('ActiveState')!='active'
                or any(states[unit].get(k)!=old.get(k) for k in
                    ('MainPID','NRestarts','ExecMainStartTimestampMonotonic','unit_sha256'))):
            socket_stops.append('protected_change:'+unit)
    if baseline and value.get('boot_id')!=baseline.get('boot_id'):socket_stops.append('server_reboot')
    if baseline:
        for unit,item in value.get('memory',{}).items():
            def counters(body):return dict((k,int(v)) for k,v in (line.split() for line in (body or '').splitlines()))
            current=counters(item.get('events'));old=counters(baseline.get('memory',{}).get(unit,{}).get('events'))
            if any(current.get(k,0)>old.get(k,0) for k in ('oom','oom_kill','oom_group_kill')):
                socket_stops.append('new_oom:'+unit)
    if any(reason in findings for reason in ('server_date_or_clock','approved_trading_calendar')):
        socket_stops.append('unverified_session_clock_or_calendar')
    return sorted(set(findings)),sorted(set(socket_stops))


def continuous_diagnostics(observer,profile,helper,sink,threads,status,metadata,*,snapshotter=None,pause=None,interval=300):
    """Remain observable after capture halts; never retry or duplicate a receiver."""
    get_snapshot=snapshotter or snapshot;pause=pause or time.sleep
    baseline=None;attempted=False;next_snapshot=0;totals=Counter();last=[];capture_stops=[];sink_failed=False
    def record(kind,**data):
        nonlocal sink_failed
        if sink_failed:return False
        try:sink.write(kind,**data);return True
        except Exception:
            sink_failed=True;observer.halt('evidence_sink_unavailable');return False
    while observer.remaining()>0 and not observer.stop_path.exists():
        if time.monotonic()>=next_snapshot:
            next_snapshot=time.monotonic()+interval
            try:
                value=get_snapshot(helper,profile,timeout=max(1,min(55,observer.remaining())))
                persisted=record('production_snapshot',snapshot=value)
                last,stops=diagnostic_assessment(value,profile,baseline)
                if baseline is None:baseline=value
                if not persisted:last.append('snapshot_not_persisted')
                if stops:capture_stops=stops;observer.halt('capture_paused_for_protection')
                record('diagnostic_findings',findings=last,capture_stops=stops,
                       capture_continues=observer.active(),snapshot_persisted=persisted)
            except Exception as error:
                last=['snapshot_failed:'+type(error).__name__]
                record('diagnostic_snapshot_failure',error_type=type(error).__name__,
                       reason=safe_stderr(str(error)),diagnostics=getattr(error,'diagnostics',None))
                capture_stops=['snapshot_unavailable'];observer.halt('capture_paused_snapshot_unavailable')
            for finding in last:
                # A bounded vocabulary prevents arbitrary remote errors growing memory.
                key=finding if finding in totals or len(totals)<128 else 'other_findings'
                totals[key]+=1
            if not attempted:
                attempted=True
                if observer.active():
                    record('direct_capture_started',planned_market_start=stamp(profile['trade_date'],'13:00:00')
                           if profile.get('plan')=='afternoon' else stamp(profile['trade_date'],'09:15:00'),
                           note='Pre-window cache is not live-market acceptance')
                    for route in ROUTES:
                        thread=threading.Thread(target=observer.worker,args=(route,None),daemon=True);threads.append(thread);thread.start()
                    thread=threading.Thread(target=observer.originals,daemon=True);threads.append(thread);thread.start()
        try:
            if not sink_failed:sink.rotate_idle()
        except Exception:sink_failed=True;observer.halt('evidence_sink_unavailable')
        metadata['diagnostics']=dict(mode='CONTINUOUS_DIAGNOSTICS',last_findings=last,findings_samples=dict(totals),
            capture_stops=capture_stops,capture_stop_reason=observer.reason if observer.stop.is_set() else None,
            snapshot_interval_seconds=interval,sink_failed=sink_failed,acceptance_status='UNVERIFIED')
        # Replacement-only bounded status remains visible even if the frame sink
        # fills. Its space is covered by Sink's reserved 1MiB control allowance.
        control=dict(at=utc(),pid=os.getpid(),**metadata['diagnostics'])
        tmp=observer.stop_path.parent/'diagnostic-status.tmp'
        tmp.write_text(json.dumps(control),encoding='utf8');tmp.replace(observer.stop_path.parent/'diagnostic-status.json')
        status('DIAGNOSTICS_ONLY_CAPTURE_STOPPED' if observer.stop.is_set() else 'DIRECT_CAPTURING_WITH_DIAGNOSTICS')
        pause(max(.001,min(2,observer.remaining())))
    if observer.stop_path.exists():observer.halt('operator_stop_file')
    elif totals and not observer.stop.is_set():observer.reason='diagnostics_complete_with_findings'


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute',action='store_true');parser.add_argument('--profile',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True);parser.add_argument('--helper',type=Path,required=True)
    parser.add_argument('--lock',type=Path,required=True)
    mode=parser.add_mutually_exclusive_group()
    mode.add_argument('--continuous-diagnostics',action='store_true',
                        help='Start now; record business failures and keep diagnostics alive after own sockets stop')
    mode.add_argument('--capture-first',action='store_true',
                        help='Receive from 09:14:30 without remote preflight; diagnostic failures never gate capture')
    args=parser.parse_args(argv)
    profile=validate_profile(json.loads(args.profile.read_text(encoding='utf8')))
    day=profile['trade_date'];afternoon=profile.get('plan')=='afternoon'
    prestart=stamp(day,'12:59:30' if afternoon else '09:14:30')
    start=stamp(day,'13:00:00' if afternoon else '09:15:00');end=stamp(day,'15:41:00')
    if not args.execute:
        print(json.dumps(dict(mode='DRY_RUN_NO_NETWORK',prestart=prestart,start=start,end=end,limits=profile['limits'],
            capture_start=prestart if args.capture_first else start,preflight_required=not args.capture_first)));return 0
    if not args.capture_first and set(profile.get('deployed_generation',{}))!=set(profile['components']):raise ValueError('approved deployment generation required')
    if profile['base_url']!='ws://192.168.251.1:26001':raise ValueError('approved stable ingress required')
    code_root=Path(__file__).resolve().parents[2]
    if subprocess.check_output(['git','rev-parse','HEAD'],cwd=code_root,text=True).strip()!=profile['collector_commit']:
        raise ValueError('isolated collector Git identity mismatch')
    control=Path(profile['control_root']).resolve()
    if args.output.resolve().parent!=control/'artifacts' or args.lock.resolve()!=control/'artifacts/acceptance-production-consumer.lock':
        raise ValueError('output/shared-lock scope')
    if shutil.disk_usage(control).free<5*GIB:raise BudgetStop('local_disk_reserve')
    if time.time()>=end or prestart-time.time()>86400:raise ValueError('outside approved start horizon')
    args.lock.parent.mkdir(parents=True,exist_ok=True)
    with args.lock.open('a+b') as lock:
        if os.name=='nt':
            import msvcrt
            lock.seek(0,2)
            if not lock.tell():lock.write(b'0');lock.flush()
            lock.seek(0);msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        else:
            import fcntl
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        args.output.mkdir(exist_ok=False)
        if os.name=='nt':
            sid=subprocess.check_output(['whoami','/user','/fo','csv','/nh']).decode('mbcs').strip().split(',')[-1].strip('"')
            subprocess.run(['icacls',str(args.output),'/inheritance:r','/grant:r',f'*{sid}:(OI)(CI)F','*S-1-5-18:(OI)(CI)F'],check=True,capture_output=True)
        sink=Sink(args.output);observer=(CaptureFirstObserver if args.capture_first else SplitObserver)(sink,end,args.output/'STOP',profile)
        metadata=dict(pid=os.getpid(),started_at=utc(),run_id=args.output.name,requested_start=start,prestart=prestart,scheduled_end=end,
            plan=profile.get('plan','day'),
            production_commit=profile['production_commit'],collector_commit=profile['collector_commit'],python=sys.executable,
            code_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            snapshot_sha256=hashlib.sha256(SNAPSHOT.read_bytes()).hexdigest(),
            imported_sink_sha256=hashlib.sha256(Path(sys.modules[Sink.__module__].__file__).read_bytes()).hexdigest(),
            helper_sha256=hashlib.sha256(args.helper.read_bytes()).hexdigest(),
            profile_sha256=hashlib.sha256(args.profile.read_bytes()).hexdigest(),argv=sys.argv,
            coverage_complete=False,market_correctness='UNVERIFIED',capacity_50_connections='NOT_EXECUTED',
            continuous_diagnostics=args.continuous_diagnostics,capture_first=args.capture_first,
            preflight_required=not args.capture_first)
        (args.output/'started.json').write_text(json.dumps(metadata,indent=2),encoding='utf8')
        threads=[]
        def status(state):
            value=dict(at=utc(),pid=os.getpid(),state=state,**sink.state(),
                       stop_reason=observer.reason if not observer.active() else None,capture_first=args.capture_first,
                       business_first=observer.business_first,business_last=observer.business_last,
                       diagnostics=metadata.get('diagnostics'))
            tmp=args.output/'status.tmp';tmp.write_text(json.dumps(value),encoding='utf8');tmp.replace(args.output/'status.json')
        try:
            if args.capture_first:
                while observer.active() and time.time()<prestart:
                    status('STANDBY_CAPTURE_AT_125930' if afternoon else 'STANDBY_CAPTURE_AT_091430')
                    observer.wait(min(30,prestart-time.time()))
                if observer.active():
                    capture_first_diagnostics(observer,profile,args.helper,sink,threads,status,metadata)
            if args.continuous_diagnostics:
                continuous_diagnostics(observer,profile,args.helper,sink,threads,status,metadata)
            while observer.active() and time.time()<prestart:
                status('STANDBY_UNTIL_125930' if afternoon else 'STANDBY_UNTIL_091430');observer.wait(min(30,prestart-time.time()))
            if observer.active():
                baseline=snapshot(args.helper,profile);sink.write('production_snapshot',snapshot=baseline)
                safety_gate(baseline,profile)
                status('ARMED_WAITING_FOR_0915');observer.wait(max(0,start-time.time()))
            if observer.active():
                if time.time()>start+1:sink.write('initial_coverage_gap',from_wall=start,to_wall=time.time())
                current=snapshot(args.helper,profile);sink.write('production_snapshot',snapshot=current);safety_gate(current,profile,baseline)
                for route in ROUTES:
                    thread=threading.Thread(target=observer.worker,args=(route,None),daemon=True);threads.append(thread);thread.start()
                thread=threading.Thread(target=observer.originals,daemon=True);threads.append(thread);thread.start()
                next_snapshot=time.monotonic()+300
                while observer.active():
                    sink.rotate_idle()
                    if time.monotonic()>=next_snapshot or time.time()>=end-20:
                        current=snapshot(args.helper,profile,timeout=max(1,min(55,observer.remaining())));sink.write('production_snapshot',snapshot=current)
                        safety_gate(current,profile,baseline);next_snapshot=time.monotonic()+300
                        if time.time()>=stamp(day,'15:40:30'):
                            objects=current.get('split_cleanup_objects',{})
                            if (objects.get('wal_facts')!=0 or objects.get('clickhouse_bars')!=0
                                    or any(objects.get(lane,{}).get('book_rows',0) or objects.get(lane,{}).get('outbox_rows',0) for lane in ('l1','l2'))):
                                raise BudgetStop('owned_realtime_cleanup_not_verified')
                            sink.write('postclose_cleanup_verified',objects=objects);observer.reason='postclose_checks_finished';break
                    status('CAPTURING' if time.time()<stamp(day,'15:00:03') else
                           'DRAINING_ACCEPTED_OUTPUT' if time.time()<stamp(day,'15:00:10') else 'OBSERVING_POSTCLOSE')
                    observer.wait(2)
            if observer.stop_path.exists():observer.halt('operator_stop_file')
        except Exception as error:
            observer.halt(str(error) if isinstance(error,BudgetStop) else 'observer_failure_'+type(error).__name__)
            try:sink.write('observer_failure',error_type=type(error).__name__,reason=str(error),
                           diagnostics=getattr(error, 'diagnostics', None))
            except Exception:pass
        finally:
            metadata['business_first']=observer.business_first;metadata['business_last']=observer.business_last
            metadata['original_coverage']='SERIAL_PERIODIC_PROBES'
            metadata['g00_unlocked']=False
            metadata['market_criteria']='NOT_SIGNED'
            final=finish_run(observer,threads,metadata,args.output)
            if not final['threads_still_alive']:
                status('FINISHED_'+final['execution_status'])
            else:
                (args.output/'status.json').write_text(json.dumps(dict(state='FINISHED_FAIL',pid=os.getpid(),
                    final_report='final.json',reason='receiver_shutdown_timeout')),encoding='utf8')
        return 0 if final['execution_status']=='PASS' else 2


if __name__=='__main__':raise SystemExit(main())
