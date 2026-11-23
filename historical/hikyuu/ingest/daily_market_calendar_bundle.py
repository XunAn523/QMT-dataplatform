"""Hash-bound exchange-calendar evidence for one daily run."""
import hashlib
import json
import re
from pathlib import Path

from historical.hikyuu.ingest.daily_market_calendar import MARKETS, valid_open


def encode(evidence,plan_sha256):
    if not isinstance(plan_sha256,str) or not re.fullmatch(r'[0-9a-f]{64}',plan_sha256):
        raise ValueError('Invalid plan digest')
    if (not isinstance(evidence,dict) or evidence.get('schema')!='terminal-daily-calendar-evidence-v1'
            or evidence.get('production_writes') is not False or evidence.get('cache_deleted') is not False
            or not isinstance(evidence.get('markets'),dict) or set(evidence['markets'])!=set(MARKETS)):
        raise ValueError('Invalid calendar evidence')
    day=evidence.get('trade_day')
    for market in MARKETS:
        item=evidence['markets'][market]
        if not isinstance(item,dict) or item.get('status') not in ('OPEN_CONFIRMED','UNCONFIRMED'):
            raise ValueError('Invalid market calendar status')
        if item['status']=='OPEN_CONFIRMED' and not valid_open(evidence,market,day):
            raise ValueError('Invalid confirmed market day')
    payload=json.dumps(dict(schema='terminal-daily-calendar-bundle-v1',plan_sha256=plan_sha256,
                            trade_day=day,evidence=evidence),sort_keys=True,ensure_ascii=True,
                       separators=(',',':'),allow_nan=False).encode()
    if len(payload)>65536: raise ValueError('Calendar evidence too large')
    return payload


def decode(payload,expected_sha,plan_sha,day):
    if not isinstance(expected_sha,str) or not re.fullmatch(r'[0-9a-f]{64}',expected_sha):
        raise ValueError('Invalid calendar digest')
    if not isinstance(payload,bytes) or len(payload)>65536:
        raise ValueError('Invalid calendar payload')
    if hashlib.sha256(payload).hexdigest()!=expected_sha: raise ValueError('Calendar digest differs')
    item=json.loads(payload)
    if (item.get('schema')!='terminal-daily-calendar-bundle-v1' or item.get('plan_sha256')!=plan_sha
            or item.get('trade_day')!=day or encode(item.get('evidence'),plan_sha)!=payload):
        raise ValueError('Calendar identity differs')
    return item['evidence']


def load(path,expected_sha,plan_sha,day):
    path=Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size>65536:
        raise ValueError('Invalid calendar evidence file')
    return decode(path.read_bytes(),expected_sha,plan_sha,day)
