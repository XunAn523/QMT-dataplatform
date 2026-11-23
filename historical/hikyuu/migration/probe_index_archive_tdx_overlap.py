"""Read-only overlap comparison of Hikyuu HDF5 and official TDX index bars."""
import hashlib
import json
from pathlib import Path

from probe_index_archive_coverage import PERIODS, ROOT, SAMPLES
from probe_index_kline_feasibility import HOST, MARKETS, MODULE_SHA256, PORT
from test_qmt_isolated import PYTHON


SOURCE = {'DAY': (9, 0), '1MIN': (8, 3200), '5MIN': (0, 0)}
FIELDS = ('openPrice', 'highPrice', 'lowPrice', 'closePrice', 'transAmount', 'transCount')


def stamp(bar, period):
    day = 10000 * bar['year'] + 100 * bar['month'] + bar['day']
    return day * 10000 + (0 if period == 'DAY' else 100 * bar['hour'] + bar['minute'])


def encoded(bar):
    return {field: int(bar[source] * 1000) for field, source in
            zip(FIELDS[:4], ('open', 'high', 'low', 'close'))} | {
                'transAmount': int(bar['amount']),
                'transCount': int(bar['vol'] * 1000)}


def compare(api, h5py, period, folder, suffix, market, code):
    category, offset = SOURCE[period]
    bars = api.get_index_bars(category, MARKETS[market], code, offset, 800)
    if not bars:
        return dict(status='TDX_EMPTY', period=period, market=market, code=code,
                    category=category, offset=offset)
    path = ROOT / folder / (market.lower() + '_' + suffix + '.h5')
    node_name = '/data/' + market + code
    with h5py.File(path, 'r') as handle:
        if node_name not in handle:
            return dict(status='HDF5_NODE_MISSING', period=period, market=market, code=code)
        node = handle[node_name]
        recent = node[max(0, len(node) - 65536):]
        archive = {int(row['datetime']): row for row in recent}
    overlapping = [(stamp(bar, period), bar, archive[stamp(bar, period)])
                   for bar in bars if 202403070000 <= stamp(bar, period) < 202610100000
                   and stamp(bar, period) in archive]
    field_matches = {}
    for field in FIELDS:
        field_matches[field] = sum(int(saved[field]) == encoded(bar)[field]
                                   for _, bar, saved in overlapping)
    scales = {}
    for field in FIELDS[-2:]:
        scales[field] = {str(factor): sum(int(saved[field]) * factor == encoded(bar)[field]
                                          for _, bar, saved in overlapping)
                         for factor in (1, 10, 100, 1000)}
    examples = [dict(datetime=when,
                     tdx=encoded(bar),
                     hdf5={field: int(saved[field]) for field in FIELDS})
                for when, bar, saved in overlapping[-3:]]
    return dict(status='OVERLAP_COMPARED', period=period, market=market, code=code,
                category=category, offset=offset, tdx_rows=len(bars),
                tdx_first=stamp(bars[0], period), tdx_last=stamp(bars[-1], period),
                overlapping_rows=len(overlapping), exact_field_matches=field_matches,
                scale_matches=scales, examples=examples)


def main():
    import h5py
    from pytdx.hq import TdxHq_API
    package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
    if hashlib.sha256((package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest() != MODULE_SHA256:
        raise ValueError('Installed Hikyuu TDX importer changed')
    api = TdxHq_API()
    if not api.connect(HOST, PORT, time_out=10):
        raise ConnectionError('Official TDX endpoint unavailable')
    try:
        result = [compare(api, h5py, period, folder, suffix, market, code)
                  for period, folder, suffix in PERIODS for market, code in SAMPLES]
    finally:
        api.disconnect()
    print(json.dumps(dict(status='INDEX_ARCHIVE_TDX_OVERLAP_PROBED_NO_WRITES',
                          production_writes=False, comparisons=result),
                     ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
