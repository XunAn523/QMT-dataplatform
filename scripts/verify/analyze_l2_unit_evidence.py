"""Offline unit evidence from one sealed acceptance slice; never approves policy.

Cumulative quote volume and displayed depth size are separate fields. Matching
price*trade_volume to amount cannot establish a quote depth or order size unit.
"""
import argparse
import base64
from collections import Counter
from decimal import Decimal, InvalidOperation
import gzip
from hashlib import sha256
import json
from pathlib import Path


ROUTES = {
    '/ws/quote': 'l1_tick',
    '/ws/poller/l2/quote': 'l2_quote',
    '/ws/poller/l2/order': 'l2_order',
    '/ws/poller/l2/transaction': 'l2_transaction',
}
MAX_COMPRESSED = 64 * 1024**2
MAX_LOGICAL = 128 * 1024**2
MAX_LINES = 100000


def number(value):
    if type(value) not in (int, float, str):
        return None
    try:
        result = Decimal(str(value))
    except InvalidOperation:
        return None
    return result if result.is_finite() else None


def record_checks(feed, row):
    """Return independent checks, not a boolean 'all quantities verified'."""
    result = {}
    if feed in ('l1_tick', 'l2_quote'):
        volume, raw = number(row.get('volume')), number(row.get('pvolume'))
        if volume is not None and raw is not None and volume > 0 and raw > 0:
            result['cumulative_volume_100_ratio'] = abs(raw - 100 * volume) <= 50
            result['pvolume_minus_100_volume'] = str(raw - 100 * volume)
        amount, low, high = (number(row.get(k)) for k in ('amount', 'low', 'high'))
        if raw is not None and raw > 0 and all(v is not None for v in (amount, low, high)) and 0 < low <= high:
            result['amount_per_pvolume_within_day_range'] = low <= amount / raw <= high
        # No dimensional identity links the following fields to cumulative volume.
        result['depth_unit_verified'] = False
    elif feed == 'l2_transaction':
        if row.get('tradeFlag') == 3:
            result['excluded_cancel'] = True
            return result
        price, volume, amount = (number(row.get(k)) for k in ('price', 'volume', 'amount'))
        if all(v is not None and v > 0 for v in (price, volume, amount)):
            product = price * volume
            tolerance = max(Decimal('.01'), abs(amount) * Decimal('1e-10'))
            result['amount_equals_price_volume'] = abs(amount - product) <= tolerance
            result['amount_equals_price_volume_100'] = abs(amount - 100 * product) <= tolerance
            result['amount_over_price_volume'] = str(amount / product)
        else:
            result['unusable_trade'] = True
    elif feed == 'l2_order':
        result['order_unit_verified'] = False
    return result


def summarize(records):
    groups = {}
    for item in records:
        key = item['symbol'], item['feed_kind']
        group = groups.setdefault(key, dict(symbol=key[0], feed_kind=key[1], samples=0, checks=Counter(), examples=[]))
        group['samples'] += 1
        checks = record_checks(key[1], item['record'])
        for name, value in checks.items():
            if type(value) is bool:
                group['checks'][name + ('_true' if value else '_false')] += 1
        if len(group['examples']) < 3:
            group['examples'].append(dict(location=item['location'], checks=checks,
                fields={k: item['record'][k] for k in (
                    'time', 'price', 'amount', 'volume', 'pvolume', 'low', 'high',
                    'askVol', 'bidVol', 'entrustNo', 'entrustDirection', 'buyNo', 'sellNo', 'tradeFlag'
                ) if k in item['record']}))
    return dict(schema='l2-native-units.observation.v1', groups=[groups[k] for k in sorted(groups)],
                evidence_origin='OBSERVED_CAPTURE', unit_policy_approved=False,
                cumulative_quantity_is_not_depth_quantity=True, production_modified=False)


def read_slice(path, manifest):
    path, manifest = Path(path), Path(manifest)
    if path.is_symlink() or manifest.is_symlink():
        raise ValueError('symlink evidence rejected')
    entries = []
    with manifest.open('rb') as stream:
        for index, line in enumerate(stream):
            if index >= 128 or len(line) > 65536:
                raise ValueError('manifest budget')
            entries.append(json.loads(line))
    shard = int(path.name.split('-')[1].split('.')[0])
    matching = [e for e in entries if e['shard'] == shard]
    if len(matching) != 1 or not matching[0].get('closed_at'):
        raise ValueError('one sealed manifest entry required')
    entry = matching[0]
    if not 0 < path.stat().st_size == entry['bytes'] <= MAX_COMPRESSED:
        raise ValueError('compressed size budget or mismatch')
    digest = sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024**2), b''):
            digest.update(chunk)
    if digest.hexdigest() != entry['sha256']:
        raise ValueError('sealed slice hash mismatch')
    offset = 0
    first = last = None
    records, seen = [], {}
    with gzip.open(path, 'rb') as stream:
        for index in range(MAX_LINES + 1):
            line = stream.readline(2 * 1024**2 + 1)
            if not line:
                break
            if index == MAX_LINES or len(line) > 2 * 1024**2 or offset + len(line) > MAX_LOGICAL:
                raise ValueError('logical evidence budget')
            item = json.loads(line)
            if item.get('capture_shard') != shard or item.get('byte_offset') != offset:
                raise ValueError('evidence offset mismatch')
            offset += len(line)
            mono = item.get('monotonic_ns')
            if type(mono) is int:
                first = mono if first is None else min(first, mono)
                last = mono if last is None else max(last, mono)
                if last - first > 301 * 10**9:
                    raise ValueError('slice exceeds five-minute window allowance')
            route = item.get('route')
            if item.get('kind') != 'frame' or route not in ROUTES:
                continue
            wire = base64.b64decode(item['frame_b64'], validate=True)
            if len(wire) != item['wire_length'] or sha256(wire).hexdigest() != item['sha256']:
                raise ValueError('application frame hash mismatch')
            event = json.loads(wire)
            if event.get('event_type') != 'raw.latest':
                continue
            payload = event['payload']
            if payload.get('feed_kind') != ROUTES[route]:
                raise ValueError('route and feed differ')
            rows = payload.get('records')
            if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
                raise ValueError('latest-single-record contract required')
            identity = (payload.get('source_session_id'), payload.get('source_generation'),
                        payload['symbol'], ROUTES[route], payload.get('symbol_period_seq'))
            if identity[-1] is None or identity[0] is None:
                raise ValueError('source identity unavailable')
            record_hash = sha256(json.dumps(rows[0], sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()
            if identity in seen:
                if seen[identity] != record_hash:
                    raise ValueError('conflicting record for one source identity')
                continue
            seen[identity] = record_hash
            records.append(dict(symbol=payload['symbol'], feed_kind=ROUTES[route], record=rows[0],
                location=dict(file=str(path), shard=shard, byte_offset=item['byte_offset'],
                              frame_sha256=item['sha256'], source_identity=list(identity))))
    if offset != entry['logical_bytes']:
        raise ValueError('logical size mismatch')
    result = summarize(records)
    result['slice'] = dict(path=str(path), sha256=entry['sha256'], rows=index, logical_bytes=offset,
                           span_ns=None if first is None else last-first, closed_at=entry['closed_at'])
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--capture', required=True)
    parser.add_argument('--manifest', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    result = read_slice(args.capture, args.manifest)
    with Path(args.output).open('x', encoding='utf8', newline='\n') as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
        stream.write('\n')
    print(json.dumps(dict(groups=len(result['groups']), slice=result['slice'], unit_policy_approved=False)))


if __name__ == '__main__':
    main()
