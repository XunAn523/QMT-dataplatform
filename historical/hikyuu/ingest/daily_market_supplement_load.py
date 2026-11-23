"""Validate a supplement index and every referenced immutable artifact."""
import hashlib
import json
import re

from historical.hikyuu.ingest.daily_market_supplement_index import decode as decode_index
from historical.hikyuu.ingest.daily_market_supplement_manifest import decode as decode_manifest


def _digest(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9a-f]{64}', value):
        raise ValueError('Invalid supplement artifact digest')
    return value


def load(index_key, read):
    """read(kind, filename, max_bytes) returns bytes from an authenticated store."""
    _digest(index_key)
    index = decode_index(read('supplements', 'index_' + index_key + '.json', 4096), index_key)
    manifest_sha = index['manifest_sha256']
    manifest = read('supplements', 'supplement_' + manifest_sha + '.json', 65536)
    if hashlib.sha256(manifest).hexdigest() != manifest_sha:
        raise ValueError('Supplement manifest hash differs')
    meta = json.loads(manifest)
    if not isinstance(meta, dict):
        raise ValueError('Invalid supplement manifest')
    old_calendar = _digest(meta.get('original_calendar_sha256'))
    new_calendar = _digest(meta.get('calendar_sha256'))
    old = read('plans', 'plan_' + index['original_plan_sha256'] + '.json', 4*1024*1024)
    new = read('plans', 'plan_' + index['plan_sha256'] + '.json', 4*1024*1024)
    original_calendar = read('calendars', 'calendar_' + old_calendar + '.json', 65536)
    updated_calendar = read('calendars', 'calendar_' + new_calendar + '.json', 65536)
    value = decode_manifest(manifest, manifest_sha, old, new, original_calendar, updated_calendar)
    listing_sha = hashlib.sha256(json.dumps(value['listing_dates'], sort_keys=True,
                                            separators=(',', ':')).encode()).hexdigest()
    if (listing_sha != index['listing_dates_sha256'] or value['trade_day'] != index['trade_day']
            or value['plan_sha256'] != index['plan_sha256']
            or value['original_plan_sha256'] != index['original_plan_sha256']):
        raise ValueError('Supplement index and manifest disagree')
    return index, value
