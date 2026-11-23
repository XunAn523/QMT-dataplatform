"""Derive a hash-bound quarterly market schedule from reviewed metadata."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import sys

from historical.hikyuu.ingest.market_minute_contract import expected_quarters, load_plan

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from historical.hikyuu.ingest.freeze_market_minute_plan import DELIVERY as PLAN_ROOT

PLAN_SHA = '7e12ae726d8d11c4d5f28f1e144a9a6ad8f43ba4fafc0a938c00a7b5dd8fd4a1'
METADATA_SHA = 'ef764c1a898c264768e2bb653324872eeec678d2144c767f688651f85781eb79'
METADATA = Path('/data/projects/test_home/deliveries/historical/hikyuu_terminal_samples') / ('market-metadata-' + METADATA_SHA + '.json')


def derive(plan, metadata):
    if (metadata.get('status') != 'TERMINAL_MARKET_METADATA_CAPTURED_NO_DOWNLOAD'
            or metadata.get('production_writes') is not False
            or metadata.get('market_data_downloaded') is not False
            or metadata.get('cache_deleted') is not False or metadata.get('plan_sha256') != PLAN_SHA):
        raise ValueError('Terminal metadata contract differs')
    securities, records = plan['securities'], metadata.get('symbols', [])
    if len(records) != len(securities) or [r.get('code') for r in records] != [r['symbol'] for r in securities]:
        raise ValueError('Terminal metadata universe/order differs from frozen plan')
    counts = Counter(r.get('status') for r in records)
    if dict(counts) != metadata.get('counts') or set(counts) - {'OBSERVED', 'NO_INSTRUMENT_DETAIL', 'INSTRUMENT_DETAIL_ERROR'}:
        raise ValueError('Terminal metadata counts differ')
    scoped, groups, beijing = [], Counter(), Counter()
    for item, observed in zip(securities, records):
        category = item['category']
        is_observed = observed.get('status') == 'OBSERVED'
        valid_date = observed.get('open_date_valid') is True
        open_date = observed.get('OpenDate') if valid_date else None
        if valid_date and (not isinstance(open_date, str) or not re.fullmatch(r'[0-9]{8}', open_date)):
            raise ValueError('Invalid terminal OpenDate evidence')
        if is_observed and not observed.get('identity_matches'):
            identity_state = 'IDENTITY_REVIEW'
        elif is_observed and observed.get('ExchangeID') not in ('', item['symbol'][-2:]):
            identity_state = 'EXCHANGE_REVIEW'
        elif is_observed:
            identity_state = 'OBSERVED'
        else:
            identity_state = observed.get('status')
        groups[(category, identity_state)] += 1
        if item['symbol'].endswith('.BJ') and category == 'stock':
            if not valid_date:
                beijing['terminal_open_date_unavailable'] += 1
            else:
                recorded = str(item['recorded_start'])
                if not re.fullmatch(r'[0-9]{8}', recorded):
                    beijing['database_start_unavailable'] += 1
                elif recorded == open_date:
                    beijing['same_date'] += 1
                elif recorded < open_date:
                    beijing['database_earlier'] += 1
                else:
                    beijing['database_later'] += 1
        scoped.append(dict(**item, terminal_status=identity_state,
                           terminal_open_date=open_date,
                           terminal_exchange=observed.get('ExchangeID'),
                           terminal_expire_date=observed.get('ExpireDate')))
    quarters = expected_quarters()
    plan_data = dict(schema='terminal-market-quarter-plan-v1', status='QUARTER_PLAN_PREPARED_NOT_STARTED',
        parent_plan_sha256=PLAN_SHA, terminal_metadata_sha256=METADATA_SHA,
        production_writes=False, market_data_downloaded=False, period='1m', adjustment='none', fill_data=False,
        volume_policy='SOURCE_UNCHANGED', window_policy='MARKET_QUARTER_92_V1',
        cache_group_size=2, securities=scoped, windows=quarters,
        provisional_tasks=len(scoped)*len(quarters),
        policies=plan['policies'],
        limitations=['No task or instrument is silently excluded based solely on current metadata',
                     'OpenDate and database startDate are leads, not verified exchange-listing facts',
                     'Beijing pre-exchange history must not be imported; boundary handling remains required',
                     'Quarter chunk size and throughput require actual end-to-end verification',
                     'Conversion losses must be recorded and not silently published'])
    return plan_data, groups, beijing


def main():
    plan_raw = (PLAN_ROOT / ('plan_' + PLAN_SHA + '.json')).read_bytes()
    plan = load_plan(plan_raw, PLAN_SHA)
    meta_raw = METADATA.read_bytes()
    if hashlib.sha256(meta_raw).hexdigest() != METADATA_SHA:
        raise ValueError('Terminal metadata hash differs')
    result, groups, beijing = derive(plan, json.loads(meta_raw))
    payload = json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
    digest = hashlib.sha256(payload).hexdigest()
    path = PLAN_ROOT / ('quarter_plan_' + digest + '.json')
    if path.exists():
        if path.is_symlink() or path.read_bytes() != payload:
            raise ValueError('Existing quarter plan differs')
    else:
        import os, uuid
        temp = PLAN_ROOT / ('.' + uuid.uuid4().hex + '.partial')
        try:
            with temp.open('xb') as output:
                output.write(payload)
                output.flush()
                os.fsync(output.fileno())
            temp.chmod(0o644)
            try:
                os.link(temp, path)
            except FileExistsError:
                if path.is_symlink() or path.read_bytes() != payload:
                    raise ValueError('Concurrent quarter plan differs')
        finally:
            temp.unlink(missing_ok=True)
    print(json.dumps(dict(status=result['status'], securities=len(result['securities']),
        quarters=len(result['windows']), provisional_tasks=result['provisional_tasks'],
        by_category_status=[dict(category=k[0], terminal_status=k[1], count=v) for k, v in sorted(groups.items())],
        beijing_date_comparison=dict(beijing), production_writes=False,
        volume_policy=result['volume_policy'], plan_sha256=digest, plan=str(path)), ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
