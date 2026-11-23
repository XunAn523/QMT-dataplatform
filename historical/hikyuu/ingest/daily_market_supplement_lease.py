"""Validate a short-lived receiver lease before starting a supplement capture."""
import json
import re

LEASE_LIMIT = 1024 * 1024


def decode(payload, index_key, plan_sha, now):
    if not isinstance(payload,bytes) or len(payload)>LEASE_LIMIT:
        raise ValueError('Invalid supplement lease')
    value=json.loads(payload)
    fields={'schema','index_key','plan_sha256','run_id','expires_at'}
    if (not isinstance(value,dict) or set(value) not in (fields,fields|{'symbols','fresh_symbols'})
            or value.get('schema')!='terminal-daily-supplement-lease-v1'
            or value.get('index_key')!=index_key or value.get('plan_sha256')!=plan_sha
            or not isinstance(value.get('run_id'),str)
            or not re.fullmatch(r'[0-9a-f]{32}',value['run_id'])
            or type(value.get('expires_at')) is not int
            or not now+15 <= value['expires_at'] <= now+180):
        raise ValueError('Supplement receiver lease is stale or invalid')
    if 'symbols' in value:
        symbols,fresh=value['symbols'],value['fresh_symbols']
        if (not isinstance(symbols,list) or not symbols or len(symbols)>20000 or not isinstance(fresh,list)
                or any(not isinstance(x,str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',x) for x in symbols+fresh)
                or symbols != sorted(set(symbols)) or fresh != sorted(set(fresh))
                or not set(fresh).issubset(symbols)):
            raise ValueError('Invalid supplement lease scope')
    return value
