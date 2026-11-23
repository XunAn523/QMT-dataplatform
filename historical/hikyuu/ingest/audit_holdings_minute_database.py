"""Read-only database coverage snapshot for the accepted holdings universe."""
from collections import Counter
import datetime as dt
import hashlib
import json
from pathlib import Path
import tempfile

from historical.hikyuu.ingest.plan_holdings_minute import ROOT, auth_and_db, durable_json, inventory, validate_symbols

BASE = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance'
ORIGINAL = BASE / 'holdings_minute_inventory/inventory_zqkmephf/report.json'


def audit(db, original, progress=None):
    if original.get('status') != 'HOLDINGS_MINUTE_INVENTORY_NO_WRITES':
        raise ValueError('Unexpected original inventory')
    symbols = validate_symbols([item['symbol'] for item in original['symbols']])
    if len(symbols) != 26:
        raise ValueError('Expected the 26 accepted holdings')
    result = inventory(db, symbols, dt.date(2020, 1, 1), dt.date(2024, 3, 6), progress)
    for item in result['symbols']:
        months = Counter()
        for day in item['days']:
            months[day['day'][:7]] += 1
        item['trading_dates_with_rows_by_month'] = dict(sorted(months.items(), reverse=True))
        item['range_rows'] = sum(int(day['rows']) for day in item['days'])
        item['range_duplicate_rows'] = sum(int(day['rows']) - int(day['unique_dates']) for day in item['days'])
    result['status'] = 'HOLDINGS_MINUTE_DATABASE_SNAPSHOT_NO_WRITES'
    result['limitations'].append('Presence per day does not prove source coverage or minute completeness.')
    return result


def main():
    original_bytes = ORIGINAL.read_bytes()
    original = json.loads(original_bytes)
    _, db = auth_and_db()
    result = audit(db, original, lambda done, total: print('DATABASE_PROGRESS: {}/{}'.format(done, total), flush=True)
                   if done % 5 == 0 or done == total else None)
    result['original_inventory_sha256'] = hashlib.sha256(original_bytes).hexdigest()
    root = BASE / 'holdings_minute_final_audit'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='database_', dir=root)) / 'report.json'
    durable_json(output, result)
    print(json.dumps(dict(status=result['status'], production_writes=False, report=str(output),
        symbols=len(result['symbols']), symbols_with_duplicates=[item['symbol'] for item in result['symbols']
            if item['range_duplicate_rows']]), ensure_ascii=False))
    for item in result['symbols']:
        dates = item['days']
        print(json.dumps(dict(code=item['symbol'], rows=item['range_rows'],
            days=len(dates), first=dates[-1]['day'] if dates else None,
            last=dates[0]['day'] if dates else None, duplicate_rows=item['range_duplicate_rows']), ensure_ascii=False))


if __name__ == '__main__':
    main()
