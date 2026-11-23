"""Persistent review holds and legacy adjustment-quality evidence. No DB writes."""
import argparse
import copy
import datetime as dt
import hashlib
import json
import re
from pathlib import Path

from hikyuu_daily_incremental import CONTROL, durable_json

PATH = CONTROL / 'weight-review' / 'ledger.json'


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                     ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def empty():
    return dict(schema_version=1, holds={}, legacy_suogu={}, change_events={})


def validate_state(value):
    required = set(empty())
    if (set(value) not in (required, required | {'update_policy'})
            or ('update_policy' in value and value['update_policy'] != 'LATEST_VALID_SOURCE')
            or any(not isinstance(value.get(name), dict)
                   for name in ('holds', 'legacy_suogu', 'change_events'))
            or any(not isinstance(v, dict) or v.get('status') != 'HELD_REQUIRES_REVIEW'
                   for v in value['holds'].values())):
        raise ValueError('Unknown ledger state; refuse automatic release')
    if value.get('schema_version') != 1:
        raise ValueError('Weight review ledger integrity failure')


def load():
    if not PATH.exists():
        raise ValueError('Weight review ledger missing; initialize from verified trial before daily updates')
    envelope = json.loads(PATH.read_text(encoding='utf-8'))
    value = envelope['data']
    if envelope['sha256'] != digest(value) or value.get('schema_version') != 1:
        raise ValueError('Weight review ledger integrity failure')
    validate_state(value)
    return value


def save(value):
    validate_state(value)
    PATH.parent.mkdir(parents=True, exist_ok=True)
    durable_json(PATH, dict(sha256=digest(value), data=value))


def held_symbols(value, market):
    return sorted([v['symbol'] for v in value['holds'].values() if v['symbol'][0] == market])


def resolved_legacy(entry):
    """Only an evidence-bound resolution can remove a historical review flag."""
    resolution = entry.get('resolution')
    return (entry.get('status') == 'RESOLVED_REVIEWED' and isinstance(resolution, dict)
            and resolution.get('status') == 'VERIFIED'
            and isinstance(resolution.get('resolution_id'), str)
            and bool(re.fullmatch(r'plan_[a-z0-9_]+', resolution['resolution_id']))
            and all(isinstance(resolution.get(name), str)
                    and bool(re.fullmatch(r'[0-9a-f]{64}', resolution[name]))
                    for name in ('repair_receipt_sha256', 'resolution_plan_sha256')))


def quality_for(value, symbol):
    """Expose review flags, never infer full acceptance from their absence."""
    if not re.fullmatch(r'(SH|SZ|BJ)\.[0-9]{6}', symbol):
        raise ValueError('Use market.code, for example SH.688316')
    market, code = symbol.split('.')
    hold = value['holds'].get(symbol)
    from weight_review_scopes import ledger_scopes
    scopes = ledger_scopes(value, market).get((market, code), [])
    legacy = sorted(v['key'][2] for v in value['legacy_suogu'].values()
                    if v['key'][:2] == [market, code]
                    and not resolved_legacy(v))
    return dict(symbol=symbol,
                status='REQUIRES_REVIEW' if hold or legacy else 'NO_KNOWN_REVIEW_FLAGS',
                incremental_weight_updates_held=('PRICE_ACTION' in scopes
                    if value.get('update_policy') != 'LATEST_VALID_SOURCE' else False),
                incremental_policy=value.get('update_policy', 'SCOPED_REVIEW'),
                historical_review_flags_only=value.get('update_policy') == 'LATEST_VALID_SOURCE',
                capital_review_required=bool(set(scopes) & {'CAPITAL_DATE', 'CAPITAL_VALUE'}),
                review_scopes=scopes, adjustment_review_required=bool('PRICE_ACTION' in scopes or legacy),
                historical_suogu_dates=legacy,
                latest_hold_evidence=hold.get('latest_evidence') if hold else None,
                full_adjustment_acceptance=False, ledger_sha256=digest(value))


def observe(value, classification, actual, evidence, timestamp):
    result = copy.deepcopy(value)
    if classification.get('historical_flags_block_updates') is False:
        # Keep the historical evidence; flags no longer impose a symbol-wide veto.
        result['update_policy'] = 'LATEST_VALID_SOURCE'
    for symbol in classification['held_symbols']:
        key = '.'.join(symbol)
        events = [e for e in classification['events'] if e['key'][:2] == symbol
                  and (classification.get('historical_flags_block_updates') is not False
                       or e.get('reason') != 'LATEST_VALID_SOURCE')]
        signature = digest(events)
        entry = result['holds'].setdefault(key, dict(symbol=symbol, status='HELD_REQUIRES_REVIEW',
                                                     first_seen=timestamp, first_evidence=evidence))
        entry.update(last_seen=timestamp, latest_evidence=evidence, latest_events=events,
                     latest_signature=signature)
        notification_key = digest([symbol, signature])
        result['change_events'].setdefault(notification_key, dict(
            symbol=symbol, evidence=evidence, first_seen=timestamp, signature=signature,
            delivery_status='NOT_SENT', kind='WEIGHT_REVIEW_CHANGED', events=events))
    for key, row in actual.items():
        if row['suogu'] != 0:
            identity = '.'.join(map(str, key))
            record = result['legacy_suogu'].setdefault(identity, dict(
                key=list(key), first_seen=timestamp, first_row=row, status='ADJUSTMENT_REQUIRES_REVIEW'))
            if record.get('status') == 'RESOLVED_REVIEWED':
                # A new nonzero value after an evidence-backed resolution is a
                # new review event, not permission to erase the prior decision.
                if not resolved_legacy(record):
                    raise ValueError('Resolved historical weight has no resolution identity')
                resolution_id = record['resolution']['resolution_id']
                record.update(status='ADJUSTMENT_REQUIRES_REVIEW', reopened_at=timestamp,
                              reopened_evidence=evidence)
                event = dict(key=list(key), reason='LEGACY_SUOGU_REAPPEARED',
                             after=row, symbol_held=True)
                notification_key = digest(['LEGACY_SUOGU_REAPPEARED', identity, resolution_id, row])
                result['change_events'].setdefault(notification_key, dict(
                    symbol=list(key[:2]), evidence=evidence, first_seen=timestamp,
                    signature=digest([event]), delivery_status='NOT_SENT',
                    kind='WEIGHT_REVIEW_CHANGED', events=[event]))
            record.update(last_seen=timestamp, latest_row=row, evidence=evidence)
    return result


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def initialize(db, plan_directory):
    from sync_hikyuu_daily_reference_updates import load_plan, weight_target_rows, weight_fingerprint
    plan, receipt = load_plan(plan_directory)
    published = json.loads((plan_directory / 'publish.json').read_text())
    if (published.get('status') != 'HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED'
            or published.get('plan_sha256') != receipt['plan_sha256'] or not plan.get('isolate_weights')):
        raise ValueError('Seed must be an exactly verified isolated publication')
    # Existing ledger must never be replaced by initialization, including replay.
    if PATH.exists():
        value = load()
        return dict(status='WEIGHT_REVIEW_LEDGER_ALREADY_EXISTS', production_writes=False,
                    held_symbols=len(value['holds']), legacy_suogu_rows=len(value['legacy_suogu']))
    value = empty()
    stamp = now()
    fingerprints = {m: weight_fingerprint(db, m) for m in plan['weights']}
    for market, item in plan['weights'].items():
        actual = weight_target_rows(db, market)
        if len(actual) != int(fingerprints[market]['rows']):
            raise ValueError('Duplicate or incomplete target snapshot')
        value = observe(value, item['classification'], actual, str(plan_directory), stamp)
    if any(weight_fingerprint(db, m) != fp for m, fp in fingerprints.items()):
        raise ValueError('Weights changed during review inventory')
    save(value)
    return dict(status='WEIGHT_REVIEW_LEDGER_INITIALIZED_NO_DB_WRITES', production_writes=False,
                held_symbols=len(value['holds']), legacy_suogu_rows=len(value['legacy_suogu']),
                legacy_suogu_symbols=len({tuple(v['key'][:2]) for v in value['legacy_suogu'].values()}),
                change_events=len(value['change_events']), notifications_sent=0, ledger=str(PATH))


def main():
    from hikyuu_clickhouse_auth import load_auth
    from import_first_minute_day import MinuteDB
    from run_hikyuu_daily_incremental import daily_run_lock
    from sync_hikyuu_daily_reference_updates import writer_lock
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seed-plan', type=Path, required=True)
    args = parser.parse_args()
    with daily_run_lock(), writer_lock():
        result = initialize(MinuteDB(load_auth()), args.seed_plan.resolve())
    print(json.dumps(result, ensure_ascii=False))


if __name__ == '__main__':
    main()
