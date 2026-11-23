"""Read-only inventory and bounded official TDX index K-line depth probe."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON


HOST, PORT = '180.101.48.170', 7709
MODULE_SHA256 = '83496b8776ac3b2f858d1b378d54c31950a4cf788c7869e4dad50c2faa35e477'
MARKETS = {'SH': 1, 'SZ': 0, 'BJ': 2}  # Installed Hikyuu common_pytdx.py mapping.
SAMPLES = (('SH', '000001'), ('SZ', '399001'), ('BJ', '899050'))
PERIODS = {'DAY': ('day_k', 9, (0, 800, 1600)),
           '1MIN': ('min_k', 8, (0, 800, 1600, 3200, 6400, 12800, 25600, 51200, 79200, 160000)),
           '5MIN': ('min5_k', 0, (0, 800, 1600, 3200, 6400, 12800, 25600, 51200, 79200, 160000))}


def bar_time(bar, period):
    keys = ('year', 'month', 'day') if period == 'DAY' else ('year', 'month', 'day', 'hour', 'minute')
    return '-'.join(str(bar[key]).zfill(2 if key != 'year' else 4) for key in keys[:3]) + (
        '' if period == 'DAY' else ' ' + str(bar['hour']).zfill(2) + ':' + str(bar['minute']).zfill(2))


def bars_summary(bars, period):
    if bars is None:
        return {'rows': 0, 'response': 'NONE'}
    dates = [bar_time(bar, period) for bar in bars]
    return {'rows': len(bars), 'response': 'BARS',
            'first': min(dates) if dates else None,
            'last': max(dates) if dates else None}


def inventory(db):
    stocks = db.rows("SELECT market,code,name,startDate,endDate FROM hku_base.stock "
                     "WHERE type=2 ORDER BY market,code")
    keys = [(row['market'], row['code']) for row in stocks]
    if (not stocks or len(keys) != len(set(keys))
            or any(market not in MARKETS or len(code) != 6 for market, code in keys)
            or any(key not in keys for key in SAMPLES)):
        raise ValueError('Official index directory has missing, duplicate or unexpected identities')
    counts = dict(sorted(Counter(row['market'] for row in stocks).items()))
    target = []
    for market, code in SAMPLES:
        for period, (table, _, _) in PERIODS.items():
            row = db.rows("SELECT count() AS rows,min(date) AS first,max(date) AS last "
                          "FROM hku_data." + table + " WHERE market='" + market
                          + "' AND code='" + code + "'")[0]
            target.append(dict(market=market, code=code, period=period, **row))
    return stocks, counts, target


def source_probe(api):
    result = []
    for market, code in SAMPLES:
        for period, (_, category, offsets) in PERIODS.items():
            for offset in offsets:
                try:
                    bars = api.get_index_bars(category, MARKETS[market], code, offset, 800)
                    sample = bars_summary(bars, period)
                except Exception as exc:
                    sample = {'rows': 0, 'response': 'ERROR', 'error': str(exc)[:250]}
                result.append(dict(market=market, code=code, period=period,
                                   category=category, offset=offset, **sample))
    return result


def main():
    package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
    module_hash = hashlib.sha256((package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest()
    if module_hash != MODULE_SHA256:
        raise ValueError('Installed official index K-line importer changed')
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    stocks, counts, target = inventory(MinuteDB(auth))
    from pytdx.hq import TdxHq_API
    api = TdxHq_API()
    if not api.connect(HOST, PORT, time_out=10):
        raise ConnectionError('Official TDX endpoint unavailable')
    try:
        probes = source_probe(api)
    finally:
        api.disconnect()
    report = dict(status='INDEX_KLINE_FEASIBILITY_PROBED_NO_WRITES',
                  production_writes=False, tdx_host=HOST, tdx_port=PORT,
                  official_module_sha256=module_hash, index_identities=len(stocks),
                  indices_by_market=counts, index_directory_examples=[
                      row for row in stocks if (row['market'], row['code']) in SAMPLES],
                  existing_target_samples=target, source_probes=probes,
                  limitations='Bounded sample requests, not full index source coverage or target audit.')
    out = BASE / 'index_kline_feasibility'
    out.mkdir(parents=True, exist_ok=True)
    path = Path(tempfile.mkdtemp(prefix='run_', dir=out)) / 'report.json'
    report['report_path'] = str(path)
    durable_json(path, report)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
