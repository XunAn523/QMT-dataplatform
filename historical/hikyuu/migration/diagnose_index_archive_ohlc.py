"""Summarize close-outside-range exceptions in pinned index minute archives."""
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

from audit_index_archive_inventory import ARCHIVES, END, START
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, source_identity
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


PERIODS = (('1MIN', 'merge_fixed_1min', '1min'),
           ('5MIN', 'merge_fixed_5min', '5min'))
EXPECTED = {
    '1MIN': dict(nodes=564, rows=81909661, exceptions=520),
    '5MIN': dict(nodes=565, rows=16416731, exceptions=205),
}
CHUNK = 65536


def chunk_exceptions(data, np):
    opening = data['openPrice']
    high = data['highPrice']
    low = data['lowPrice']
    close = data['closePrice']
    other = (low <= 0) | (low > opening) | (high < opening) | (high < low)
    if other.any():
        raise ValueError('Archive has an OHLC exception beyond close-outside-range')
    selected = np.flatnonzero((low > close) | (high < close))
    result = []
    for position in selected:
        values = {name: int(data[name][position]) for name in
                  ('datetime', 'openPrice', 'highPrice', 'lowPrice', 'closePrice')}
        if values['lowPrice'] > values['closePrice']:
            direction = 'close_below_low'
            delta = values['lowPrice'] - values['closePrice']
        else:
            direction = 'close_above_high'
            delta = values['closePrice'] - values['highPrice']
        result.append(dict(**values, direction=direction, delta=delta))
    return result


def scan(keys, h5py, np):
    details, summaries = [], {}
    for period, folder, suffix in PERIODS:
        rows = nodes = 0
        identities = set()
        by_market, by_clock, by_delta, by_direction = (Counter() for _ in range(4))
        first = last = None
        for market in ('BJ', 'SH', 'SZ'):
            path = ARCHIVES / folder / (market.lower() + '_' + suffix + '.h5')
            if not path.is_file():
                raise FileNotFoundError(path)
            with h5py.File(path, 'r') as handle:
                for identity_market, code in keys:
                    if identity_market != market:
                        continue
                    node_name = '/data/' + market + code
                    if node_name not in handle:
                        continue
                    nodes += 1
                    node = handle[node_name]
                    for offset in range(0, len(node), CHUNK):
                        chunk = node[offset:min(offset + CHUNK, len(node))]
                        stamps = chunk['datetime']
                        data = chunk[(stamps >= START) & (stamps < END)]
                        rows += len(data)
                        for item in chunk_exceptions(data, np):
                            item.update(period=period, market=market, code=code)
                            details.append(item)
                            identities.add((market, code))
                            stamp = item['datetime']
                            first = stamp if first is None else min(first, stamp)
                            last = stamp if last is None else max(last, stamp)
                            by_market[market] += 1
                            by_clock[f'{stamp % 10000:04d}'] += 1
                            by_delta[str(item['delta'])] += 1
                            by_direction[item['direction']] += 1
        expected = EXPECTED[period]
        if (nodes != expected['nodes'] or rows != expected['rows']
                or sum(by_market.values()) != expected['exceptions']):
            raise ValueError(period + ' archive count changed since quality audit')
        summaries[period] = dict(
            source_nodes=nodes, source_rows=rows,
            exception_rows=sum(by_market.values()),
            affected_identities=len(identities), first=first, last=last,
            by_market=dict(sorted(by_market.items())),
            by_clock=dict(sorted(by_clock.items())),
            by_delta=dict(sorted(by_delta.items(), key=lambda item: int(item[0]))),
            by_direction=dict(sorted(by_direction.items())))
    return details, summaries


def write_details(path, details):
    digest = hashlib.sha256()
    with path.open('wb') as stream:
        for row in sorted(details, key=lambda item: (
                item['period'], item['market'], item['code'], item['datetime'])):
            encoded = (json.dumps(row, separators=(',', ':')) + '\n').encode()
            stream.write(encoded)
            digest.update(encoded)
        stream.flush()
        os.fsync(stream.fileno())
    return digest.hexdigest()


def console_summary(report):
    periods = {}
    for period, detail in report['by_period'].items():
        periods[period] = {name: detail[name] for name in (
            'source_nodes', 'source_rows', 'exception_rows', 'affected_identities',
            'first', 'last', 'by_market', 'by_direction')}
        for name in ('by_clock', 'by_delta'):
            counts = Counter(detail[name])
            periods[period][name + '_top'] = dict(counts.most_common(10))
            periods[period][name + '_distinct'] = len(counts)
    return {name: report[name] for name in (
        'status', 'production_writes', 'index_identities', 'exception_rows',
        'exceptions_sha256', 'report_directory')} | {'by_period': periods}


def main():
    import h5py
    import numpy as np

    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    keys, identity_hash = source_identity(MinuteDB(auth))
    if identity_hash != EXPECTED_IDENTITY_SHA256:
        raise ValueError('Index identity scope changed')
    details, summaries = scan(keys, h5py, np)
    parent = BASE / 'index_archive_ohlc_diagnosis'
    parent.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    detail_hash = write_details(out / 'exceptions.jsonl', details)
    report = dict(status='INDEX_ARCHIVE_OHLC_EXCEPTIONS_DIAGNOSED_NO_WRITES',
                  production_writes=False, index_identities=len(keys),
                  identity_sha256=identity_hash, by_period=summaries,
                  exception_rows=len(details), exceptions_sha256=detail_hash,
                  report_directory=str(out),
                  limitations=('Describes stored HDF5 values; it does not alter bars or prove '
                               'that the vendor close is an executable intraminute trade.'))
    durable_json(out / 'report.json', report)
    print(json.dumps(console_summary(report), ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
