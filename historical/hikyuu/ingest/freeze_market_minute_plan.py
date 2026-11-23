"""Freeze the approved 2022-2024 source-value market universe without DB writes."""
from datetime import date
import hashlib
import json
from pathlib import Path
import re
import sys

from historical.hikyuu.ingest.plan_holdings_minute import reverse_months

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))

INVENTORY = ROOT / ('artifacts/historical/hikyuu/terminal_acceptance/'
                    'market_minute_backfill_inventory/inventory__1vyjcox/report.json')
STOCK_PILOT = ROOT / ('artifacts/historical/hikyuu/terminal_acceptance/'
                      'market_minute_pilots/pilot_hcwqvhyb/report.json')
ASSET_ROOT = ROOT / ('artifacts/historical/hikyuu/migration_20240307/'
                      'terminal-asset-first-20240306')
DELIVERY = Path('/data/projects/test_home/deliveries/historical/hikyuu_market_minute_plans')
STOCK_CODES = {'002523.SZ', '301118.SZ', '601009.SH', '688239.SH', '920339.BJ', '600519.SH'}
ASSET_CODES = {'510300.SH', '159915.SZ', '000001.SH', '399001.SZ', '899050.BJ'}
KINDS = {'stock': {1, 3, 8, 9, 11}, 'etf': {5}, 'index': {2}}


def digest(payload):
    return hashlib.sha256(payload).hexdigest()


def validate_inventory(inventory):
    if (inventory.get('status') != 'MARKET_MINUTE_BACKFILL_INVENTORY_NO_WRITES'
            or inventory.get('production_writes') is not False or inventory.get('period') != '1m'
            or inventory.get('start') != '2022-01-01' or inventory.get('end') != '2024-03-06'):
        raise ValueError('Inventory is not the reviewed minute range')
    candidates = inventory.get('candidates', [])
    if len(candidates) != 8250 or inventory.get('blocked'):
        raise ValueError('Candidate count or unresolved identities differ')
    seen = set()
    result = []
    for row in candidates:
        symbol, kind = row['symbol'], row['category']
        if (not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', symbol) or symbol in seen
                or kind not in KINDS or int(row['type']) not in KINDS[kind]
                or int(row['valid']) not in (0, 1)):
            raise ValueError('Invalid, repeated or mismatched candidate identity')
        seen.add(symbol)
        result.append({key: row[key] for key in ('symbol', 'name', 'category', 'type', 'valid',
                                                   'recorded_start', 'recorded_end')})
    return sorted(result, key=lambda r: r['symbol'])


def validate_stock_pilot(report):
    if (report.get('status') != 'MARKET_MINUTE_PILOT_VERIFIED_EMPTY_SOURCES_RECORDED'
            or report.get('production_writes') is not True):
        raise ValueError('Stock pilot did not finish successfully')
    rows = report.get('completed', [])
    if len(rows) != len(STOCK_CODES) or {r['code'] for r in rows} != STOCK_CODES:
        raise ValueError('Stock pilot identities differ')
    if any(int(r['source_rows']) != 964 or int(r['encoding_loss_rows']) != 0 for r in rows):
        raise ValueError('Stock pilot source or encoding result differs')
    if not any(r['code'] == '600519.SH' and r['replay'] is True and not r['production_writes'] for r in rows):
        raise ValueError('Verified no-write stock replay missing')


def validate_asset_receipt(code, receipt):
    if (receipt.get('status') != 'ASSET_SAMPLE_PUBLISHED_VERIFIED' or receipt.get('code') != code
            or receipt.get('day') != '20240306' or receipt.get('source_rows') != 241
            or receipt.get('client_readback') is not True or receipt.get('volume_policy') != 'SOURCE_UNCHANGED'):
        raise ValueError('ETF/index source-value pilot proof differs: ' + code)


def build_plan(inventory, stock_pilot, asset_receipts, hashes):
    candidates = validate_inventory(inventory)
    categories = {row['symbol']: row['category'] for row in candidates}
    if (any(categories.get(code) != 'stock' for code in STOCK_CODES)
            or any(categories.get(code) != ('etf' if code in {'510300.SH', '159915.SZ'} else 'index')
                   for code in ASSET_CODES)):
        raise ValueError('Approved pilot identities missing from the frozen universe')
    validate_stock_pilot(stock_pilot)
    if set(asset_receipts) != ASSET_CODES:
        raise ValueError('Expected five ETF/index proofs')
    for code, receipt in asset_receipts.items():
        validate_asset_receipt(code, receipt)
    windows = [dict(start=item['start'].replace('-', ''), end=item['end'].replace('-', ''))
               for item in reverse_months(date(2022, 1, 1), date(2024, 3, 6))]
    return dict(schema='terminal-market-minute-plan-v1', status='FROZEN_PLAN_NOT_STARTED',
        production_writes=False, market_data_downloaded=False, period='1m', adjustment='none',
        fill_data=False, start='20220101', end='20240306', volume_policy='SOURCE_UNCHANGED',
        source_proof_sha256=hashes, securities=candidates, windows=windows,
        provisional_task_count=len(candidates)*len(windows),
        policies=dict(existing_keys='PRESERVE_IDENTICAL_OR_REVIEW_CONFLICT',
            empty_source='RECORD_UNRESOLVED', index_volume='SOURCE_UNCHANGED',
            beijing_pre_exchange_history='DO_NOT_MERGE_PRE_LISTING_HISTORY',
            terminal_cache='DELETE_ONLY_AFTER_FULL_FILE_ACK', conversion_loss='RECORD_FOR_REVIEW'),
        limitations=['A listed calendar month does not prove trades or source availability',
                     'Recorded catalog start/end are not automatically trusted as listing dates',
                     'Existing source inventory predates later pilots; live keys are rechecked before insert',
                     'The frozen plan does not itself start or guarantee full historical recovery'])


def main():
    inventory_bytes, stock_bytes = INVENTORY.read_bytes(), STOCK_PILOT.read_bytes()
    asset_payloads = {code: (ASSET_ROOT / code.replace('.', '_') / 'completed.json').read_bytes()
                      for code in ASSET_CODES}
    hashes = dict(inventory=digest(inventory_bytes), stock_pilot=digest(stock_bytes),
                  asset_pilots={code: digest(value) for code, value in sorted(asset_payloads.items())})
    plan = build_plan(json.loads(inventory_bytes), json.loads(stock_bytes),
                      {code: json.loads(value) for code, value in asset_payloads.items()}, hashes)
    payload = json.dumps(plan, sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')
    plan_hash = digest(payload)
    if DELIVERY.is_symlink() or DELIVERY.parent.resolve() != DELIVERY.parent:
        raise ValueError('Unexpected delivery path')
    DELIVERY.mkdir(parents=True, exist_ok=True, mode=0o755)
    path = DELIVERY / ('plan_' + plan_hash + '.json')
    if path.exists():
        if path.is_symlink() or path.read_bytes() != payload:
            raise ValueError('Existing plan differs')
    else:
        # Publish a hash-addressed immutable file atomically; it carries no credentials.
        import os, uuid
        temp = DELIVERY / ('.' + uuid.uuid4().hex + '.partial')
        try:
            with temp.open('xb') as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
            temp.chmod(0o644)
            try:
                os.link(temp, path)
            except FileExistsError:
                if path.is_symlink() or path.read_bytes() != payload:
                    raise ValueError('Concurrent plan differs')
        finally:
            temp.unlink(missing_ok=True)
    print(json.dumps(dict(status=plan['status'], production_writes=False,
        securities=len(plan['securities']), months=len(plan['windows']),
        provisional_tasks=plan['provisional_task_count'], volume_policy=plan['volume_policy'],
        sha256=plan_hash, plan=str(path)), ensure_ascii=False), flush=True)
if __name__ == '__main__':
    main()
