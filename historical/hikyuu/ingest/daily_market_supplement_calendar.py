"""Select exchange-calendar evidence actually used by the original daily run."""
import hashlib
import re

from historical.hikyuu.ingest.daily_market_backpressure import validate_result
from historical.hikyuu.ingest.daily_market_calendar_bundle import decode
from historical.hikyuu.ingest.daily_market_run_plan import load_plan
from historical.hikyuu.ingest.daily_scratch_publication import digest


def select(original, original_sha, acknowledgements, calendars):
    plan = load_plan(original, original_sha)
    day = plan['trade_day']
    allowed = {item['symbol'] for item in plan['securities']}
    evidence_hashes = set()
    if len(acknowledgements) > 20000 or len(calendars) > 20000:
        raise ValueError('Supplement evidence inventory exceeds limit')
    for ack in acknowledgements:
        if not isinstance(ack, dict):
            raise ValueError('Invalid original daily acknowledgement')
        if ack.get('status') != 'SYMBOL_VERIFIED':
            continue
        code, bundle = ack.get('code'), ack.get('bundle_sha256')
        if code not in allowed or not isinstance(bundle, str) or not re.fullmatch(r'[0-9a-f]{64}', bundle):
            raise ValueError('Original acknowledgement identity differs')
        validate_result(ack, original_sha, day, code, bundle)
        evidence_sha = ack.get('calendar_evidence_sha256')
        if not isinstance(evidence_sha, str) or not re.fullmatch(r'[0-9a-f]{64}', evidence_sha):
            raise ValueError('Original acknowledgement lacks calendar evidence')
        evidence_hashes.add(evidence_sha)
    if not evidence_hashes:
        raise ValueError('No original daily acknowledgement for calendar evidence')
    matches = []
    for payload in calendars:
        if not isinstance(payload, bytes) or len(payload) > 65536:
            raise ValueError('Invalid calendar artifact')
        sha = hashlib.sha256(payload).hexdigest()
        try:
            evidence = decode(payload, sha, original_sha, day)
        except (ValueError, KeyError, TypeError):
            continue
        if digest(evidence) in evidence_hashes:
            matches.append((sha, payload))
    if not matches:
        raise ValueError('No accepted original calendar artifact')
    return min(matches, key=lambda item:item[0])
