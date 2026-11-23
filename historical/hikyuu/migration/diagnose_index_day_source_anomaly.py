"""Read-only diagnosis of the pinned SH880006 daily source anomaly."""
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

from audit_index_archive_inventory import ARCHIVES, lower_bound
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_index_archive_tdx_overlap import encoded, stamp
from probe_index_kline_feasibility import HOST, MARKETS, MODULE_SHA256, PORT
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON


MARKET, CODE, DAY = 'SH', '880006', 20240311
FIELDS = ('openPrice', 'highPrice', 'lowPrice', 'closePrice',
          'transAmount', 'transCount')


def quality(values):
    low, opening = values['lowPrice'], values['openPrice']
    high, close = values['highPrice'], values['closePrice']
    rules = []
    if low <= 0:
        rules.append('low_nonpositive')
    if low > opening:
        rules.append('low_above_open')
    if low > close:
        rules.append('low_above_close')
    if high < opening:
        rules.append('high_below_open')
    if high < close:
        rules.append('high_below_close')
    return dict(valid=not rules, rules=rules)


def hdf5_rows(h5py):
    path = ARCHIVES / 'merge_fixed_day/sh_day.h5'
    with h5py.File(path, 'r') as handle:
        node = handle['/data/' + MARKET + CODE]
        position = lower_bound(node, DAY * 10000)
        result = []
        for index in range(max(0, position - 1), min(len(node), position + 2)):
            row = node[index]
            values = {field: int(row[field]) for field in FIELDS}
            result.append(dict(datetime=int(row['datetime']), values=values,
                               quality=quality(values)))
        return str(path), result


def main():
    import h5py
    from pytdx.hq import TdxHq_API

    package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
    module_hash = hashlib.sha256((package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest()
    if module_hash != MODULE_SHA256:
        raise ValueError('Installed Hikyuu official index importer changed')
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    metadata = db.rows("SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock "
                       "WHERE market='SH' AND code='880006'")
    if len(metadata) != 1 or int(metadata[0]['type']) != 2:
        raise ValueError('Pinned index metadata changed')
    api = TdxHq_API()
    if not api.connect(HOST, PORT, time_out=10):
        raise ConnectionError('Official TDX endpoint unavailable')
    try:
        bars = api.get_index_bars(9, MARKETS[MARKET], CODE, 0, 800)
    finally:
        api.disconnect()
    if not isinstance(bars, list):
        raise ValueError('Official TDX source unavailable')
    matching = [bar for bar in bars if stamp(bar, 'DAY') // 10000 == DAY]
    if len(matching) != 1:
        raise ValueError('Expected one official TDX anomaly row')
    source = matching[0]
    source_values = encoded(source)
    raw = {name: source[name] for name in
           ('year', 'month', 'day', 'open', 'high', 'low', 'close', 'amount', 'vol')}
    archive_path, archive = hdf5_rows(h5py)
    report = dict(status='INDEX_DAY_SOURCE_ANOMALY_DIAGNOSED_NO_WRITES',
                  production_writes=False, index_metadata=metadata[0],
                  target_day=DAY, tdx_host=HOST, tdx_raw=raw,
                  tdx_encoded=source_values, tdx_quality=quality(source_values),
                  hdf5_path=archive_path, hdf5_nearby_rows=archive,
                  official_module_sha256=module_hash)
    parent = BASE / 'index_day_source_anomaly'
    parent.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    report['report_directory'] = str(out)
    durable_json(out / 'report.json', report)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
