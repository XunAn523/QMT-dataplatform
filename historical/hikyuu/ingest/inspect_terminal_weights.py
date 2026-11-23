"""Read-only production reference inventory for selecting adjustment test dates."""
import json
import os
from pathlib import Path
import sys
import tempfile


def main():
    if os.name != 'posix' or os.geteuid() != 0:
        raise RuntimeError('Run on Linux using sudo python3')
    repo = Path(__file__).resolve().parents[3]
    sys.path.insert(0, str(repo / 'historical/hikyuu/migration'))
    from hikyuu_clickhouse_auth import load_auth
    from test_qmt_isolated import Connection
    auth = load_auth()
    db = Connection(auth['url'], auth['usr'], auth['pwd'], True)
    predicate = "market='SH' AND code='600000'"
    queries = {
        'stock': "SELECT * FROM hku_base.stock WHERE " + predicate,
        'history_summary': "SELECT count() AS rows,uniqExact(date) AS dates,min(date) AS first_date,max(date) AS last_date FROM hku_base.stkweight WHERE " + predicate,
        'duplicate_dates': "SELECT date,count() AS rows FROM hku_base.stkweight WHERE " + predicate + " GROUP BY date HAVING rows>1 ORDER BY date",
        'events_2019_2021_raw': "SELECT market,code,date,countAsGift,countForSell,priceForSell,bonus,countOfIncreasement,totalCount,freeCount,suogu FROM hku_base.stkweight WHERE " + predicate + " AND date>=20190101 AND date<=20211231 ORDER BY date",
    }
    result = {'status': 'WEIGHT_INVENTORY_ONLY_NOT_ADJUSTMENT_ACCEPTANCE',
              'production_writes': False, 'symbol': '600000.SH'}
    try:
        for label, sql in queries.items():
            result[label] = db.rows(sql)
    except Exception as exc:
        raise RuntimeError(str(exc).replace(auth['pwd'], '[REDACTED]')) from None
    base = repo / 'artifacts/historical/hikyuu/terminal_acceptance'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='weight_inventory_', dir=base))
    result['report_directory'] = str(out)
    (out / 'report.json').write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
    print('STATUS: ' + result['status'])
    print('SYMBOL: ' + result['symbol'])
    print('HISTORY: ' + json.dumps(result['history_summary'], ensure_ascii=True))
    print('DUPLICATE_DATES: ' + str(len(result['duplicate_dates'])))
    events = result['events_2019_2021_raw']
    actions = [r for r in events if any(r[k] for k in
               ('countAsGift', 'countForSell', 'bonus', 'countOfIncreasement', 'suogu'))]
    print('EVENTS_2019_2021: ' + str(len(events)) + '; PRICE_ACTION_DATES: '
          + ','.join(str(r['date']) for r in actions))
    print('REPORT: ' + str(out / 'report.json'))


if __name__ == '__main__':
    main()
