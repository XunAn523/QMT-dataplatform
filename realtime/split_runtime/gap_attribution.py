"""Read-only attribution of existing labeled transport counters; no raw changes."""
from decimal import Decimal, InvalidOperation
import json
import math
from pathlib import Path
import re

METRIC = re.compile(r'^data_platform_realtime_(input_gap_total|role_up|telemetry_age_seconds)\{([^}]*)\}\s+([-+0-9.eE]+)$')
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)=("(?:[^"\\]|\\.)*")(?:,|$)')
IDENTITY_FIELDS = ('unit','pid','boot_id','start_ticks','release','unit_start_mono_us')


def process_metric_binding(unit, state, release, boot_id, *, proc_root=Path('/proc')):
    """Read a few procfs files once. Never return environment or complete argv."""
    try:
        pid=int(state['MainPID'])
        if pid<=0 or not boot_id or not re.fullmatch('[0-9a-f]{40}',release or ''):return None
        root=proc_root/str(pid)
        def small(name,maximum=131072):
            with (root/name).open('rb') as f:
                value=f.read(maximum+1)
            if len(value)>maximum:raise ValueError('proc budget')
            return value
        def started():return int(small('stat',8192).rsplit(b')',1)[1].split()[19])
        start=started()
        args=small('cmdline').decode().strip('\0').split('\0')
        if args.count('--role')!=1 or 'realtime.runtime.role_service' not in args:return None
        role=args[args.index('--role')+1]
        if role not in ('raw-worker','l2-worker','bar-worker','legacy-gateway','ws-gateway','fitted-gateway'):return None
        allow={'DATA_PLATFORM_REALTIME_DEPLOY_COLOR','DATA_PLATFORM_REALTIME_REPLICA_INDEX',
               'DATA_PLATFORM_REALTIME_SHARD_INDEX','DATA_PLATFORM_ORIGINAL_WS_ROUTE',
               'DATA_PLATFORM_REALTIME_WS_ROUTE','DATA_PLATFORM_REALTIME_RELEASE_COMMIT'}
        env={}
        for field in small('environ').split(b'\0'):
            key,sep,value=field.partition(b'=')
            if sep and key.decode(errors='replace') in allow:env[key.decode()]=value.decode()
        if env.get('DATA_PLATFORM_REALTIME_RELEASE_COMMIT')!=release:return None
        if started()!=start:return None
        replica_index=int(env.get('DATA_PLATFORM_REALTIME_REPLICA_INDEX','0'))
        shard_index=int(env.get('DATA_PLATFORM_REALTIME_SHARD_INDEX','0'))
        color=env.get('DATA_PLATFORM_REALTIME_DEPLOY_COLOR','').strip()
        if color not in ('','blue','green') or not 0<=replica_index<=3 or not 0<=shard_index<=255:return None
        replica='r0' if role=='raw-worker' else f'r{replica_index}'
        if role in ('l2-worker','bar-worker'):replica=f's{shard_index}-r{replica_index}'
        if role=='legacy-gateway':
            route=env.get('DATA_PLATFORM_ORIGINAL_WS_ROUTE')
            routes={'/ws/quote':'quote','/ws/poller/l2/quote':'l2quote',
                    '/ws/poller/l2/order':'order','/ws/poller/l2/transaction':'transaction'}
            if route:
                if route not in routes:return None
                replica+='-original-'+routes[route]
        if role=='ws-gateway':
            route=env.get('DATA_PLATFORM_REALTIME_WS_ROUTE')
            if route:
                if route not in ('/ws/raw','/ws/bars','/ws/l2-book'):return None
                replica+='-'+route.rsplit('/',1)[1]
        if color and role!='raw-worker':replica=color+'-'+replica
        return dict(series=role+'/'+replica,identity=dict(unit=unit,pid=pid,boot_id=boot_id,
            start_ticks=start,release=release,unit_start_mono_us=state.get('ExecMainStartTimestampMonotonic')))
    except (OSError,ValueError,IndexError,KeyError,UnicodeError):return None


def input_gap_window(payload, previous, *, bindings, stale_seconds=15):
    """Keep original labels. A restart/reset cannot offset another consumer's gap."""
    result=dict(schema='component-input-gap.v1',status='UNVERIFIED',components={},issues=[],
        legacy_aggregate_total=0,gap_events_delta=None,new_gap_detected=False,
        missing_sequence_count=None,removed_series=[],
        measurement='transport_sequence_gap_intervals; not_unique_lost_market_events')
    if len(payload)>2*1024*1024:
        result['issues'].append('metrics_budget_exceeded');return result
    values={};telemetry={}
    for line in payload.splitlines():
        match=METRIC.fullmatch(line)
        if match is None:continue
        field,label_text,number=match.groups();labels={};pos=0
        try:
            for label in LABEL.finditer(label_text):
                if label.start()!=pos or label[1] in labels:raise ValueError('labels')
                labels[label[1]]=json.loads(label[2]);pos=label.end()
            if pos!=len(label_text) or not all(labels.get(k) for k in ('role','replica')):raise ValueError('labels')
            base=labels['role']+'/'+labels['replica']
            extras={k:v for k,v in labels.items() if k not in ('role','replica')}
            key=base+(' | '+json.dumps(extras,sort_keys=True) if extras else '')
            if field=='input_gap_total':
                value=Decimal(number)
                if not value.is_finite() or value<0 or value!=value.to_integral_value():raise ValueError('counter')
                if key in values:raise ValueError('duplicate series')
                if len(values)>=128:raise ValueError('series budget')
                values[key]=(labels,int(value),base)
            else:
                value=float(number)
                if not math.isfinite(value) or value<0:raise ValueError('telemetry')
                if (base,field) in telemetry:raise ValueError('duplicate telemetry')
                telemetry[base,field]=value
        except (ValueError,InvalidOperation):result['issues'].append('invalid_or_duplicate_metric_series')
    old=(previous or {}).get('components',{})
    for key,(labels,value,base) in values.items():
        process=bindings.get(base)
        row=dict(labels=labels,total=value,identity=process,gap_events_delta=None,
                 missing_sequence_count=None,topic=labels.get('topic'),
                 topic_status='EXPORTED' if labels.get('topic') else 'UNVERIFIED_NOT_EXPORTED')
        result['legacy_aggregate_total']+=value
        known=(isinstance(process,dict) and all(process.get(k) is not None for k in IDENTITY_FIELDS)
               and type(process.get('pid')) is int and process['pid']>0 and bool(process.get('boot_id')))
        prior=old.get(key)
        if not known:row['reason']='process_identity_unverified'
        elif (telemetry.get((base,'role_up'))!=1 or
              not 0<=telemetry.get((base,'telemetry_age_seconds'),float('inf'))<=stale_seconds):
            row['reason']='telemetry_stale_or_missing'
        elif not prior:row['reason']='no_previous_series'
        elif prior.get('identity')!=process:row['reason']='generation_changed'
        elif prior.get('reason') in ('process_identity_unverified','telemetry_stale_or_missing'):
            row['reason']='previous_evidence_unverified'
        elif type(prior.get('total')) is not int or value<prior['total']:
            row['reason']='counter_reset_same_generation'
        else:
            row.update(reason='same_generation_delta',gap_events_delta=value-prior['total'])
            result['new_gap_detected'] |= row['gap_events_delta']>0
        result['components'][key]=row
    result['removed_series']=sorted(set(old)-set(values))
    if (values and not result['issues'] and not result['removed_series']
            and all(v['gap_events_delta'] is not None for v in result['components'].values())):
        result.update(status='AVAILABLE',gap_events_delta=sum(v['gap_events_delta'] for v in result['components'].values()))
    return result
