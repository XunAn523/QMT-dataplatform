"""Read-only, full-row quality audit of the prepared Hikyuu index archives."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

from audit_index_archive_inventory import ARCHIVES, PERIODS, START, END
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, source_identity
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


FIELDS = ('datetime', 'openPrice', 'highPrice', 'lowPrice',
          'closePrice', 'transAmount', 'transCount')
MAX_U32, MAX_U64 = 2**32 - 1, 2**64 - 1
CHUNK = 65536


def scan_node(node, period, np):
    if not set(FIELDS).issubset(node.dtype.names or ()):
        raise ValueError('Missing required Hikyuu archive fields')
    if any(node.dtype[name].kind not in 'iu' for name in FIELDS):
        raise ValueError('Non-integer Hikyuu archive field')
    rows, first, last = 0, None, None
    digest = hashlib.sha256()
    problems = Counter()
    examples = []
    for offset in range(0, len(node), CHUNK):
        chunk = node[offset:min(offset + CHUNK, len(node))]
        stamps = chunk['datetime']
        selected = (stamps >= START) & (stamps < END)
        if not selected.any():
            continue
        data = chunk[selected]
        digest.update(data.tobytes())
        stamps = data['datetime']
        previous = np.empty(len(stamps), dtype=stamps.dtype)
        previous[0] = last if last is not None else stamps[0] - 1
        previous[1:] = stamps[:-1]
        bad_order = stamps <= previous
        prices = [data[name] for name in FIELDS[1:5]]
        opening, high, low, close = prices
        ohlc_checks = {'low_nonpositive': low <= 0,
                       'low_above_open': low > opening,
                       'low_above_close': low > close,
                       'high_below_open': high < opening,
                       'high_below_close': high < close}
        bad_price = np.logical_or.reduce(tuple(ohlc_checks.values()))
        bad_bounds = np.zeros(len(data), dtype=bool)
        for price in prices:
            bad_bounds |= price > MAX_U32
        for field in ('transAmount', 'transCount'):
            bad_bounds |= (data[field] < 0) | (data[field] > MAX_U64 // 1000)
        day, clock = stamps // 10000, stamps % 10000
        bad_clock = ((clock != 0) if period == 'DAY' else
                     (clock // 100 > 23) | (clock % 100 > 59) | (clock == 0))
        if period == '5MIN':
            bad_clock |= clock % 5 != 0
        checks = {'duplicate_or_unordered': bad_order, 'bad_ohlc': bad_price,
                  'overflow_after_official_scale': bad_bounds, 'bad_clock': bad_clock,
                  'bad_calendar_fields': ((day // 100 % 100 < 1) | (day // 100 % 100 > 12)
                                          | (day % 100 < 1) | (day % 100 > 31))}
        for name, mask in checks.items():
            problems[name] += int(np.count_nonzero(mask))
            if len(examples) < 20 and mask.any():
                position = int(np.flatnonzero(mask)[0])
                example = dict(issue=name, datetime=int(stamps[position]))
                if name == 'bad_ohlc':
                    example.update({field: int(data[field][position]) for field in FIELDS[1:]})
                    example['rules'] = [rule for rule, rule_mask in ohlc_checks.items()
                                        if bool(rule_mask[position])]
                examples.append(example)
        for rule, mask in ohlc_checks.items():
            problems['ohlc_' + rule] += int(np.count_nonzero(mask))
        rows += len(data)
        first = int(stamps[0]) if first is None else first
        last = int(stamps[-1])
    return dict(rows=rows, first=first, last=last,
                source_sha256=digest.hexdigest(),
                problems=dict(problems), examples=examples)


def main():
    import h5py
    import numpy as np

    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    keys, identity_hash = source_identity(MinuteDB(auth))
    if identity_hash != EXPECTED_IDENTITY_SHA256:
        raise ValueError('Index scope changed')
    parent = BASE / 'index_archive_quality'
    parent.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    details, totals = [], {}
    for period, folder, suffix in PERIODS:
        count = Counter()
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
                        result = dict(status='NODE_MISSING', rows=0,
                                      first=None, last=None, source_sha256=None,
                                      problems={}, examples=[])
                    else:
                        result = dict(status='SCANNED', **scan_node(handle[node_name], period, np))
                    details.append(dict(period=period, market=market, code=code, **result))
                    count[result['status']] += 1
                    count['rows'] += result['rows']
                    for issue, value in result['problems'].items():
                        count[issue] += value
            print(json.dumps(dict(period=period, market=market, scanned=count['SCANNED'],
                                  rows=count['rows']), ensure_ascii=False), flush=True)
        totals[period] = dict(count)
    with (out / 'per-index.jsonl').open('w', encoding='utf-8') as stream:
        for detail in details:
            stream.write(json.dumps(detail, ensure_ascii=False) + '\n')
    issues = [dict(period=row['period'], market=row['market'], code=row['code'],
                   problems=row['problems'], examples=row['examples'])
              for row in details if any(row['problems'].values())]
    report = dict(status=('INDEX_ARCHIVE_QUALITY_ISSUES_FOUND_NO_DATABASE_WRITES' if issues
                          else 'INDEX_ARCHIVE_QUALITY_VERIFIED_NO_DATABASE_WRITES'),
                  production_writes=False, index_identities=len(keys),
                  identity_sha256=identity_hash, by_period=totals,
                  indices_with_issues=len(issues), issue_examples=issues[:30],
                  report_directory=str(out),
                  limitations='Audits stored OHLC, integer bounds, order and clock; does not prove market truth or source consistency.')
    durable_json(out / 'report.json', report)
    print(json.dumps({name: report[name] for name in (
        'status', 'production_writes', 'index_identities', 'identity_sha256',
        'by_period', 'indices_with_issues', 'report_directory', 'limitations')},
        ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
