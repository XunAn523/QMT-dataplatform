"""Validate the stable pointer to an immutable supplement manifest."""
from datetime import date
import hashlib
import json
import re


def key(original_sha, plan_sha, day):
    if (any(not isinstance(x,str) or not re.fullmatch(r'[0-9a-f]{64}',x)
            for x in (original_sha,plan_sha)) or not isinstance(day,str)
            or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}',day)):
        raise ValueError('Invalid supplement index identity')
    date.fromisoformat(day)
    return hashlib.sha256((original_sha+plan_sha+day).encode()).hexdigest()


def decode(payload, expected_key):
    if (not isinstance(payload,bytes) or len(payload)>4096
            or not isinstance(expected_key,str) or not re.fullmatch(r'[0-9a-f]{64}',expected_key)):
        raise ValueError('Invalid supplement index')
    value=json.loads(payload)
    fields={'schema','original_plan_sha256','plan_sha256','trade_day',
            'manifest_sha256','listing_dates_sha256'}
    if (not isinstance(value,dict) or set(value)!=fields
            or value.get('schema')!='terminal-daily-supplement-index-v1'
            or key(value.get('original_plan_sha256'),value.get('plan_sha256'),value.get('trade_day'))!=expected_key
            or any(not isinstance(value.get(name),str) or not re.fullmatch(r'[0-9a-f]{64}',value[name])
                   for name in ('manifest_sha256','listing_dates_sha256'))):
        raise ValueError('Supplement index identity differs')
    return value
