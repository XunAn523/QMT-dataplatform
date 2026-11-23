"""Operational cleanup identity, independent of all market/source clocks."""
from hashlib import sha256
import json,re
from datetime import date
from realtime.split_runtime.protocol import day_of

SCHEMA='realtime-housekeeping.v1'

def _digest(value):
    return sha256(json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()

def cleanup_receipt(day,completed_ns,*,pid,release,boot_id,namespace):
    value=dict(schema=SCHEMA,operational_day=day,state='DONE',completed_at_utc_ns=completed_ns,
        owner_pid=pid,release=release,boot_id=boot_id,namespace=namespace)
    value['cycle_id']=_digest(value)
    return dict(value,sha256=_digest(value))

def validate_cleanup_receipt(value,*,day,now_ns,pid,release,boot_id,namespace):
    keys={'schema','operational_day','state','completed_at_utc_ns','owner_pid','release','boot_id','namespace','cycle_id','sha256'}
    if not isinstance(value,dict) or set(value)!=keys:raise ValueError('cleanup_context_missing_or_invalid')
    row=dict(value);digest=row.pop('sha256')
    if digest!=_digest(row):raise ValueError('cleanup_context_digest')
    cycle=row.pop('cycle_id')
    if cycle!=_digest(row):raise ValueError('cleanup_context_cycle')
    if (row['schema']!=SCHEMA or row['state']!='DONE' or row['operational_day']!=day
            or date.fromisoformat(day).isoformat()!=day or row['owner_pid']!=pid or type(pid) is not int or pid<=0
            or row['release']!=release or not re.fullmatch('[a-f0-9]{40}',release or '')
            or row['boot_id']!=boot_id or not boot_id or boot_id=='UNVERIFIED' or row['namespace']!=namespace
            or type(row['completed_at_utc_ns']) is not int or not 0<row['completed_at_utc_ns']<=now_ns
            or day_of(row['completed_at_utc_ns'])!=day):
        raise ValueError('cleanup_context_identity')
    return True
