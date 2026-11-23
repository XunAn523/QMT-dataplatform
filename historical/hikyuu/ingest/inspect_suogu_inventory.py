"""Inventory nonzero suogu records without changing or classifying their meaning."""
from collections import Counter
import json
import os
from pathlib import Path
import sys
import tempfile
from historical.hikyuu.ingest.audit_weight_inventory import stream_rows, FIELDS


def main():
    if os.name != 'posix' or os.geteuid() != 0:
        raise RuntimeError('Run on Linux with sudo python3')
    repo = Path(__file__).resolve().parents[3]
    sys.path.insert(0, str(repo / 'historical/hikyuu/migration'))
    from hikyuu_clickhouse_auth import load_auth
    auth = load_auth()
    try:
        rows = list(stream_rows(auth, 'SELECT market,code,date,' + ','.join(FIELDS)
                    + ' FROM hku_base.stkweight WHERE suogu!=0 ORDER BY market,code,date'))
        stocks = {(r['market'], r['code']): r for r in stream_rows(auth,
                    'SELECT market,code,name,type,valid FROM hku_base.stock')}
    except Exception as exc:
        raise RuntimeError(str(exc).replace(auth['pwd'], '[REDACTED]')) from None
    for row in rows:
        row['stock'] = stocks.get((row['market'], row['code']))
    summary = {'status': 'SUOGU_INVENTORY_NOT_CLASSIFIED', 'production_writes': False,
               'rows': len(rows), 'symbols': len({(r['market'], r['code']) for r in rows}),
               'markets': dict(Counter(r['market'] for r in rows)),
               'years': dict(sorted(Counter(str(r['date'])[:4] for r in rows).items())),
               'below_one': sum(0 < float(r['suogu']) < 1 for r in rows),
               'equal_one': sum(float(r['suogu']) == 1 for r in rows),
               'above_one': sum(float(r['suogu']) > 1 for r in rows),
               'mixed_action_rows': sum(any(float(r[k]) != 0 for k in
                   ('countAsGift', 'countForSell', 'bonus', 'countOfIncreasement')) for r in rows)}
    base = repo / 'artifacts/historical/hikyuu/terminal_acceptance'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='suogu_inventory_', dir=base))
    (out / 'records.json').write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding='utf-8')
    (out / 'report.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    for key, value in summary.items():
        print(key.upper() + ':', json.dumps(value, ensure_ascii=False))
    print('REPORT:', out / 'report.json')


if __name__ == '__main__':
    main()
