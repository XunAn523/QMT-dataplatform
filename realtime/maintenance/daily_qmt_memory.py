"""One postclose process-lifetime boundary after verified owned-data cleanup.

The vendor exposes no verified live heap purge. Exiting the old process is the
reclamation boundary; database DELETE and Python gc are not claimed to do this.
No application release, subscription, gateway, raw writer or database is changed.
"""
from datetime import datetime, time as wall_time, timedelta, timezone
import re

SOURCE='data-platform-realtime-qmt-source.service'
DATACENTER='data-platform-realtime-qmt-datacenter.service'
OWNERS=(SOURCE,DATACENTER)
TZ=timezone(timedelta(hours=8))
IDENTITY=('MainPID','NRestarts','ExecMainStartTimestampMonotonic','ActiveState','release','unit_sha256')


class DailyRecycleBlocked(RuntimeError):
    pass


def require(value,reason):
    if not value:raise DailyRecycleBlocked(reason)


def window(now,*,starting=False,mode='postclose'):
    require(now.tzinfo is not None,'timezone_required')
    local=now.astimezone(TZ)
    require(mode in ('postclose','midday-preserve'),'maintenance_mode')
    if mode=='midday-preserve':
        require(wall_time(12,0)<=local.time().replace(tzinfo=None)<(wall_time(12,45) if starting else wall_time(12,55)),
                'midday_window')
    else:
        require(wall_time(15,40)<=local.time().replace(tzinfo=None)<wall_time(15,50) if starting else
                wall_time(15,40)<=local.time().replace(tzinfo=None)<wall_time(16,0),'postclose_window')
    return local.date().isoformat()


def validate_before(value,policy,now):
    mode=policy.get('mode','postclose');day=window(now,starting=True,mode=mode)
    if mode=='midday-preserve':require(policy.get('trade_date')==day,'one_off_trade_date')
    require(policy.get('schema')=='daily-qmt-memory.v1' and bool(policy.get('approval')),'approval_required')
    observed=datetime.fromisoformat(value['at'])
    require(observed.tzinfo is not None and abs((observed-now).total_seconds())<=60,'snapshot_stale')
    cal=value['calendar']
    require(cal.get('approval_ref') and cal['valid_from']<=day<=cal['valid_through']
            and day not in cal['closed_dates'] and now.astimezone(TZ).weekday()<5
            and value['calendar_sha256']==policy['calendar_sha256'],'trading_calendar')
    require(value['config_sha256']==policy['config_sha256'] and value['subscriptions']==policy['subscriptions'],
            'configuration_changed')
    for key in ('qmt_env_sha256','core_env_sha256','source_manifest_sha256','split_source_manifest_sha256'):
        require(value.get(key)==policy.get(key) and re.fullmatch('[0-9a-f]{64}',policy.get(key) or ''),
                'configuration_changed:'+key)
    require(value['monitor_timer']=='active' and value['pressure_policy']=='disabled-production','monitor_policy')
    require(value['guard_ok'] is True,'guard_failed')
    states=value['states'];bindings=policy['bindings']
    if policy.get('deployment_mode') == 'HOT_ONLY':
        from realtime.deployment.cold_retirement import ACTIVE_UNITS
        require(set(states) == ACTIVE_UNITS and set(bindings) == ACTIVE_UNITS, 'component_inventory')
    else:
        require(len(states)==40 and set(states)==set(bindings) and set(OWNERS)<=set(states),'component_inventory')
    for unit,state in states.items():
        require(state['ActiveState']=='active' and str(state['MainPID']).isdigit() and int(state['MainPID'])>0,
                'component_not_active')
        binding=bindings[unit]
        require(re.fullmatch('[0-9a-f]{40}',state.get('release') or '') and
                all(state.get(k)==binding.get(k) for k in ('release','unit_sha256','NRestarts')),'binding_changed')
    clean=value['cleanup']
    if mode=='postclose':
        require(clean.get('l1') is True and clean.get('l2') is True and all(
            type(clean.get(k)) is int and clean[k]==0 for k in ('wal_facts','clickhouse_bars','l1_outbox','l2_outbox')),
            'cleanup_not_complete')
    else:
        require(clean.get('l1_persistence_safe') is True and clean.get('l2_persistence_safe') is True and
            clean.get('l1') is False and clean.get('l2') is False and all(
            type(clean.get(k)) is int and clean[k]>=0 for k in ('wal_facts','clickhouse_bars')) and
            clean.get('l1_outbox')==0 and clean.get('l2_outbox')==0,'midday_state_not_quiescent')
    require(type(value['memory']['max']) is int and value['memory']['max']>0,'memory_limit_unavailable')


def protected(before,current):
    require(before['boot_id']==current['boot_id'],'host_reboot')
    require(set(before['states'])==set(current['states']),'component_inventory')
    for unit,old in before['states'].items():
        if unit not in OWNERS:
            require(all(old.get(k)==current['states'][unit].get(k) for k in IDENTITY),'protected_changed:'+unit)


def recycle(backend,policy,journal,*,clock=lambda:datetime.now(TZ),sleep=__import__('time').sleep):
    """Injected backend makes every mutation and failure boundary Mock-testable."""
    mode=policy.get('mode','postclose');day=window(clock(),starting=True,mode=mode)
    # Wait only for the existing cleanup. Never perform or broaden a deletion.
    end_wait=clock()+timedelta(seconds=90)
    while mode=='postclose' and not backend.cleanup_ready():
        window(clock(),mode=mode)
        require(clock()<end_wait,'cleanup_not_complete')
        sleep(5)
    backend.guard()
    before=backend.snapshot()
    validate_before(before,policy,clock())
    journal.claim(day)
    journal.record('BEFORE',snapshot=before,source_gap_planned=True)
    started=clock()
    deadline=started+timedelta(seconds=540)

    def check():
        require(clock()<deadline,'maintenance_time_budget')
        require(clock().astimezone(TZ).date().isoformat()==day,'maintenance_day_changed')
        window(clock(),mode=mode)

    def observe():
        check();value=backend.snapshot();protected(before,value)
        return value

    def wait(predicate,seconds,reason):
        until=clock()+timedelta(seconds=seconds)
        while True:
            check()
            if predicate():return
            require(clock()<until,reason)
            sleep(1)

    def action(op,unit):
        observe()
        backend.command(op,unit)
        journal.record(op.upper(),unit=unit)
        observe()

    try:
        action('stop',SOURCE)
        action('stop',DATACENTER)
        value=observe()
        require(all(value['states'][u]['ActiveState']=='inactive' and int(value['states'][u]['MainPID'])==0
                    for u in OWNERS),'old_owner_not_stopped')
        # Five consecutive seconds, bounded to 180s including TCP TIME_WAIT.
        quiet_since=None
        def quiet():
            nonlocal quiet_since
            if not backend.ports_quiet():quiet_since=None;return False
            quiet_since=quiet_since or clock()
            return (clock()-quiet_since).total_seconds()>=5
        wait(quiet,180,'old_sdk_ports_not_quiet')
        backend.guard()
        action('start',DATACENTER)
        wait(backend.datacenter_ready,120,'datacenter_start_timeout')
        action('start',SOURCE)
        wait(backend.subscriptions_ready,180,'source_subscription_timeout')
        stable=observe()
        for unit in OWNERS:
            s=stable['states'][unit];old=before['states'][unit]
            require(s['ActiveState']=='active' and int(s['MainPID'])>0 and s['MainPID']!=old['MainPID']
                    and s['ExecMainStartTimestampMonotonic']!=old['ExecMainStartTimestampMonotonic'],
                    'new_owner_identity')
            require(all(s.get(k)==old.get(k) for k in ('release','unit_sha256','NRestarts')),'owner_configuration_changed')
        # Real timer: at least 20s stable; any intervening drift is retained.
        stable_until=clock()+timedelta(seconds=20)
        while clock()<stable_until:
            sleep(1);current=observe()
            for unit in OWNERS:
                require(all(current['states'][unit].get(k)==stable['states'][unit].get(k) for k in IDENTITY),
                        'owner_not_stable')
        backend.guard()
        after=observe()
        require(backend.subscriptions_ready(),'source_subscription_lost')
        require(after['monitor_timer']=='active' and after['pressure_policy']=='disabled-production','monitor_policy')
        require(after['config_sha256']==before['config_sha256'] and after['subscriptions']==before['subscriptions'],
                'configuration_changed')
        require(all(after.get(k)==before.get(k) for k in ('qmt_env_sha256','core_env_sha256','source_manifest_sha256','split_source_manifest_sha256')),
                'configuration_changed')
        require(after['memory']['max']==before['memory']['max'] and
                0<=after['memory']['current']*100<after['memory']['max']*85,'memory_not_released')
        require(after['memory']['oom']==0 and after['memory']['oom_kill']==0,'new_generation_oom')
        if mode=='midday-preserve':
            require(after['cleanup']['l1'] is False and after['cleanup']['l2'] is False and all(
                after['cleanup'][key]==before['cleanup'][key] for key in ('wal_facts','clickhouse_bars','l1_outbox','l2_outbox')),
                'midday_state_changed')
            require(not any(after['cleanup'].get(lane+'_evidence_failed') is True and
                    before['cleanup'].get(lane+'_evidence_failed') is not True for lane in ('l1','l2')),
                    'new_lane_evidence_failure')
        result=dict(day=day,started_at=started.isoformat(),ended_at=clock().isoformat(),status='PASS',
            mode=mode,
            known_evidence_failures={lane:before['cleanup'].get(lane+'_evidence_failed') for lane in ('l1','l2')},
            before=before,after=after,released_bytes=max(0,before['memory']['current']-after['memory']['current']),
            source_gap_planned=True,protected_unchanged=sorted(set(before['states'])-set(OWNERS)),
            market_correctness='UNVERIFIED',database_deleted_by_maintenance=False)
        journal.record('PASS',result=result)
        journal.success(after)
        return result
    except Exception as error:
        # One claimed attempt per day. No reset-failed, second SDK or restart loop.
        journal.record('FAIL',reason=str(error) if isinstance(error,DailyRecycleBlocked) else type(error).__name__,
                       source_gap_planned=True)
        raise
