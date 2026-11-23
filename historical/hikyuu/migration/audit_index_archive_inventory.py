"""Read-only inventory of prepared Hikyuu index K-line archive nodes."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


ARCHIVES = Path('/data/projects/test_home/data-platform/data/hikyuu/history/prepared')
PERIODS = (('DAY', 'merge_fixed_day', 'day'),
           ('1MIN', 'merge_fixed_1min', '1min'),
           ('5MIN', 'merge_fixed_5min', '5min'))
START, END = 202403070000, 202610100000
EXPECTED_MARKETS = {'BJ': 1, 'SH': 209, 'SZ': 365}


def lower_bound(node, value):
    lo, hi = 0, len(node)
    while lo < hi:
        mid = (lo + hi) // 2
        if int(node[mid]['datetime']) < value:
            lo = mid + 1
        else:
            hi = mid
    return lo


def node_coverage(node):
    if not node.dtype.names or 'datetime' not in node.dtype.names:
        raise ValueError('Index archive node has no datetime field')
    if not len(node):
        return dict(status='EMPTY', rows=0, requested_rows=0)
    first, last = int(node[0]['datetime']), int(node[-1]['datetime'])
    left, right = lower_bound(node, START), lower_bound(node, END)
    if first > last or right < left:
        raise ValueError('Index archive timestamps are not ordered')
    return dict(status='FOUND', rows=len(node), first=first, last=last,
                requested_rows=right - left,
                requested_first=int(node[left]['datetime']) if right > left else None,
                requested_last=int(node[right - 1]['datetime']) if right > left else None)


def inventory(db, h5py):
    stocks = db.rows('SELECT market,code FROM hku_base.stock WHERE type=2 ORDER BY market,code')
    keys = [(row['market'], row['code']) for row in stocks]
    by_market = Counter(row['market'] for row in stocks)
    if (len(keys) != 575 or len(set(keys)) != len(keys)
            or dict(by_market) != EXPECTED_MARKETS):
        raise ValueError('Index directory changed since pinned feasibility probe')
    details = []
    for period, folder, suffix in PERIODS:
        for market in ('BJ', 'SH', 'SZ'):
            path = ARCHIVES / folder / (market.lower() + '_' + suffix + '.h5')
            if not path.is_file():
                raise FileNotFoundError(path)
            with h5py.File(path, 'r') as handle:
                for row in stocks:
                    if row['market'] != market:
                        continue
                    code = row['code']
                    node = '/data/' + market + code
                    detail = dict(period=period, market=market, code=code)
                    detail.update(node_coverage(handle[node]) if node in handle
                                  else dict(status='NODE_MISSING', rows=0, requested_rows=0))
                    details.append(detail)
    return stocks, details


def summarize(stocks, details):
    by_period = {}
    for period, _, _ in PERIODS:
        rows = [row for row in details if row['period'] == period]
        by_period[period] = dict(
            identities=len(rows), found=sum(row['status'] == 'FOUND' for row in rows),
            missing=sum(row['status'] == 'NODE_MISSING' for row in rows),
            empty=sum(row['status'] == 'EMPTY' for row in rows),
            requested_rows=sum(row['requested_rows'] for row in rows),
            with_start_day=sum(row.get('requested_first', 999999999999) // 10000 == 20240307
                               for row in rows if row.get('requested_first') is not None),
            missing_examples=[row for row in rows if row['status'] != 'FOUND'][:20],
            late_start_examples=[row for row in rows if row.get('requested_first') is not None
                                 and row['requested_first'] // 10000 > 20240307][:20])
    encoded = ''.join(m + c + '\n' for m, c in ((r['market'], r['code']) for r in stocks)).encode()
    return dict(index_identities=len(stocks), index_identity_sha256=hashlib.sha256(encoded).hexdigest(),
                by_period=by_period)


def main():
    import h5py
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    stocks, details = inventory(MinuteDB(auth), h5py)
    report = dict(status='INDEX_ARCHIVE_INVENTORY_PROBED_NO_WRITES',
                  production_writes=False, **summarize(stocks, details),
                  limitations='Boundary searches assume ordered archive timestamps; full row/value audit is separate.')
    parent = BASE / 'index_archive_inventory'
    parent.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    report['report_directory'] = str(out)
    durable_json(out / 'report.json', report)
    with (out / 'index-node-coverage.jsonl').open('w', encoding='utf-8') as stream:
        for row in details:
            stream.write(json.dumps(row, ensure_ascii=False) + '\n')
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
