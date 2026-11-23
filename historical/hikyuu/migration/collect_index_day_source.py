"""Capture official Hikyuu/TDX daily index bars without database writes."""
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import tempfile

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_index_kline_feasibility import HOST, MARKETS, MODULE_SHA256, PORT
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON


START, END = 20240307, 20261009
EXPECTED_MARKETS = {'BJ': 1, 'SH': 209, 'SZ': 365}
EXPECTED_IDENTITY_SHA256 = 'f395d60612ad8f84178a398d659a8aa56d15372b6e8e9b259756aafe78fcfdb8'
FIELDS = ('market', 'code', 'date', 'open', 'high', 'low', 'close', 'amount', 'volume')


def source_identity(db):
    rows = db.rows('SELECT market,code FROM hku_base.stock WHERE type=2 ORDER BY market,code')
    keys = [(row['market'], row['code']) for row in rows]
    if (len(keys) != 575 or keys != sorted(set(keys))
            or dict(Counter(market for market, _ in keys)) != EXPECTED_MARKETS):
        raise ValueError('Index identity scope changed')
    digest = hashlib.sha256(''.join(m + c + '\n' for m, c in keys).encode()).hexdigest()
    if digest != EXPECTED_IDENTITY_SHA256:
        raise ValueError('Pinned index identity list changed')
    return keys, digest


def convert_bars(bars, market, code, datetime_type):
    if bars is None:
        return [], 'SOURCE_NONE'
    if not isinstance(bars, list):
        raise ValueError('Unexpected official TDX index response type')
    dates, rows = [], []
    for bar in bars:
        try:
            date = 10000 * int(bar['year']) + 100 * int(bar['month']) + int(bar['day'])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError('Malformed official index bar date: ' + market + code) from exc
        dates.append(date)
        if not START <= date <= END:
            continue
        try:
            numbers = [float(bar[name]) for name in ('open', 'high', 'low', 'close', 'amount', 'vol')]
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError('Malformed official index bar: ' + market + code) from exc
        if (not all(math.isfinite(value) for value in numbers)
                or numbers[2] <= 0 or numbers[1] < max(numbers[0], numbers[3])
                or numbers[2] > min(numbers[0], numbers[3])
                or numbers[4] < 0 or numbers[5] < 0):
            raise ValueError('Invalid official index bar: ' + market + code + ' ' + str(date))
        epoch = datetime_type(date * 10000).timestamp_utc() // 1000000
        encoded = [int(value * 1000) for value in numbers[:4]]
        row = dict(zip(FIELDS, (market, code, epoch, *encoded,
                                int(numbers[4]), int(numbers[5] * 1000))))
        if any(value < 0 or value > 4294967295 for value in encoded):
            raise ValueError('Official index price exceeds target UInt32')
        if row['amount'] > 18446744073709551615 or row['volume'] > 18446744073709551615:
            raise ValueError('Official index turnover exceeds target UInt64')
        rows.append(row)
    if dates != sorted(set(dates)):
        raise ValueError('Official index daily response has unordered or duplicate dates')
    if len(bars) == 800 and dates and dates[0] > START:
        raise ValueError('Official index daily page does not reach requested start')
    return rows, 'BARS' if bars else 'SOURCE_EMPTY'


def main():
    from hikyuu import Datetime
    from pytdx.hq import TdxHq_API
    package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
    module_hash = hashlib.sha256((package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest()
    if module_hash != MODULE_SHA256:
        raise ValueError('Installed Hikyuu official index importer changed')
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    keys, identity_hash = source_identity(MinuteDB(auth))
    parent = BASE / 'official_index_day_source'
    parent.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    api = TdxHq_API()
    if not api.connect(HOST, PORT, time_out=10):
        raise ConnectionError('Official TDX endpoint unavailable')
    path = out / 'candidate.jsonl'
    digest = hashlib.sha256()
    counts, statuses, details = Counter(), Counter(), []
    try:
        with path.open('wb') as stream:
            for index, (market, code) in enumerate(keys, 1):
                try:
                    bars = api.get_index_bars(9, MARKETS[market], code, 0, 800)
                    if bars is None and not api.get_index_bars(9, MARKETS['SH'], '000001', 0, 1):
                        raise ConnectionError('TDX sentinel failed after empty index response')
                    rows, status = convert_bars(bars, market, code, Datetime)
                    error = None
                except Exception as exc:
                    rows, status, error = [], 'SOURCE_ERROR', str(exc)[:250]
                statuses[status] += 1
                counts[market] += len(rows)
                details.append(dict(market=market, code=code, status=status,
                                    rows=len(rows), first=rows[0]['date'] if rows else None,
                                    last=rows[-1]['date'] if rows else None, error=error))
                for row in rows:
                    data = (json.dumps(row, ensure_ascii=False, separators=(',', ':')) + '\n').encode()
                    stream.write(data)
                    digest.update(data)
                if index % 100 == 0 or index == len(keys):
                    print(json.dumps(dict(source_requests=index, captured_rows=sum(counts.values())),
                                     ensure_ascii=False), flush=True)
            stream.flush()
            os.fsync(stream.fileno())
    finally:
        api.disconnect()
    complete = not statuses['SOURCE_ERROR']
    report = dict(status=('OFFICIAL_INDEX_DAY_SOURCE_CAPTURED_NO_DATABASE_WRITES' if complete
                          else 'OFFICIAL_INDEX_DAY_SOURCE_INCOMPLETE_NO_DATABASE_WRITES'),
                  production_writes=False, source_directory=str(out),
                  captured_at_utc=datetime.now(timezone.utc).isoformat(),
                  tdx_host=HOST, tdx_port=PORT, official_module_sha256=module_hash,
                  index_identities=len(keys), identity_sha256=identity_hash,
                  source_requests=len(keys), source_statuses=dict(statuses),
                  source_rows=sum(counts.values()), source_rows_by_market=dict(counts),
                  candidate_sha256=digest.hexdigest(),
                  zero_row_examples=[row for row in details if row['rows'] == 0][:30],
                  source_errors=[row for row in details if row['status'] == 'SOURCE_ERROR'],
                  limitations='One 800-bar daily page per index; missing/empty sources remain explicit.')
    with (out / 'per-index.jsonl').open('w', encoding='utf-8') as stream:
        for row in details:
            stream.write(json.dumps(row, ensure_ascii=False) + '\n')
        stream.flush()
        os.fsync(stream.fileno())
    durable_json(out / 'report.json', report)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
