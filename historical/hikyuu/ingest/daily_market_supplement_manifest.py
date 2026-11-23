"""Hash-bound transport for a verified, immutable daily catalog supplement."""
import hashlib
import json
import re

from historical.hikyuu.ingest.daily_market_plan_supplement import prepare


def encode(original, original_sha, updated, updated_sha, calendar, calendar_sha, listing_dates):
    result = prepare(original, original_sha, updated, updated_sha, calendar, calendar_sha,
                     listing_dates)
    manifest = dict(schema='terminal-daily-supplement-v1', trade_day=result['trade_day'],
                    original_plan_sha256=original_sha, plan_sha256=updated_sha,
                    original_calendar_sha256=calendar_sha,
                    calendar_sha256=result['calendar_sha256'],
                    listing_dates=listing_dates, symbols=result['symbols'],
                    not_yet_listed=result['not_yet_listed'],
                    historical_asof_verified=False, production_writes=False)
    payload = json.dumps(manifest, sort_keys=True, ensure_ascii=True,
                         separators=(',', ':'), allow_nan=False).encode()
    if len(payload) > 65536:
        raise ValueError('Supplement manifest exceeds size limit')
    return payload, result['calendar_payload']


def decode(payload, expected_sha, original, updated, original_calendar, updated_calendar):
    if (not isinstance(payload, bytes) or len(payload) > 65536
            or not isinstance(expected_sha, str) or not re.fullmatch(r'[0-9a-f]{64}', expected_sha)
            or hashlib.sha256(payload).hexdigest() != expected_sha):
        raise ValueError('Supplement manifest hash differs')
    value = json.loads(payload)
    if not isinstance(value, dict) or value.get('schema') != 'terminal-daily-supplement-v1':
        raise ValueError('Invalid supplement manifest')
    expected, rebound = encode(original, value['original_plan_sha256'], updated,
                               value['plan_sha256'], original_calendar,
                               value['original_calendar_sha256'], value['listing_dates'])
    if payload != expected or updated_calendar != rebound:
        raise ValueError('Supplement manifest or calendar differs')
    return value
