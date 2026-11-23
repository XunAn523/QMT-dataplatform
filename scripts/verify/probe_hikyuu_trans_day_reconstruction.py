"""Bounded, read-only transaction/DAY experiment against frozen Hikyuu TDX rows."""
import argparse
from collections import Counter
import csv
import datetime as dt
from decimal import Decimal
import gzip
import hashlib
import importlib.util
import ipaddress
import json
import os
from pathlib import Path
import re
import struct
import sys
import tempfile
import time
import urllib.parse
import urllib.request

SYMBOLS = ('SH600000', 'SH688981', 'SZ000001', 'SZ300750')
DAYS = tuple('2026-10-' + str(d) for d in range(12, 17))
PLAN_SHA = '4da146277e95fcf6d69731316d8910aeaa5f7d4132deb6cb63f7dd547e8316da'
POLICY = 'HIKYUU_OFFICIAL_TDX_ALL_KLINES'
FIELDS = ('market', 'code', 'date', 'open', 'high', 'low', 'close', 'amount', 'volume')
OHLC = ('open', 'high', 'low', 'close')
ROW = struct.Struct('<2s6sIIIIIQQ')
SHANGHAI = dt.timezone(dt.timedelta(hours=8))
VARIANTS = ('ALL_RECORDS', 'POSITIVE_VOLUME', 'POSITIVE_VOLUME_SESSION')


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False,
                      separators=(',', ':')).encode('utf-8')


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def save(path, value):
    path.write_bytes(encoded(value))


def number(value):
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise ValueError('Invalid numeric field')
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError('Nonfinite numeric field')
    return result


def epoch(day):
    return int(dt.datetime.combine(dt.date.fromisoformat(day), dt.time(), SHANGHAI).timestamp())


def normalize_db(rows):
    values = []
    for row in rows:
        if set(row) != set(FIELDS):
            raise ValueError('Unexpected DAY columns')
        item = {k: row[k] if k in ('market', 'code') else int(row[k]) for k in FIELDS}
        if item['market'] + item['code'] not in SYMBOLS or item['date'] not in {epoch(d) for d in DAYS}:
            raise ValueError('DAY row outside fixed sample')
        if (min(item[k] for k in OHLC) <= 0 or item['volume'] <= 0 or item['amount'] <= 0
                or not item['low'] <= min(item['open'], item['close'])
                <= max(item['open'], item['close']) <= item['high']):
            raise ValueError('Invalid or nontrading DAY baseline')
        values.append(item)
    keys = [(r['market'] + r['code'], r['date']) for r in values]
    expected = {(s, epoch(d)) for s in SYMBOLS for d in DAYS}
    if len(keys) != len(expected) or set(keys) != expected:
        raise ValueError('DAY sample missing or duplicated; no automatic substitution')
    return sorted(values, key=lambda r: (r['market'], r['code'], r['date']))


def archive_baseline(root, output=None):
    """Prove selected rows belong to the previously verified TDX replacement."""
    control = root / 'artifacts/historical/hikyuu/migration_20240307/daily_incremental/tdx-equity-repair-20261017'
    receipt_raw = (control / 'switch.json').read_bytes()
    receipt = json.loads(receipt_raw)
    directory = Path(receipt['plan_directory']).resolve()
    directory.relative_to(control.resolve())
    raw = (directory / 'plan.json').read_bytes()
    plan = json.loads(raw)
    if (sha(raw) != PLAN_SHA or receipt.get('plan_sha256') != PLAN_SHA
            or receipt.get('status') != 'HIKYUU_DAILY_TDX_EQUITY_REPAIRED_AND_EXACTLY_VERIFIED'
            or receipt.get('production_writes') is not True
            or receipt.get('source_policy') != POLICY or plan.get('source_policy') != POLICY
            or receipt.get('accepted_dates') != list(DAYS) or plan.get('accepted_dates') != list(DAYS)):
        raise ValueError('Pinned TDX provenance receipt/plan differs')
    periods = [p for p in plan['periods'] if p['name'] == 'DAY']
    if len(periods) != 1 or periods[0]['target_table'] != 'day_k':
        raise ValueError('Expected fixed DAY repair period')
    files = periods[0]['source_files']
    if len(files) != len(DAYS) or {f['day'] for f in files} != set(DAYS):
        raise ValueError('Unexpected DAY archive dates')
    selected, evidence = [], []
    for item in files:
        path = (directory / item['file']).resolve()
        path.relative_to(directory)
        payload = path.read_bytes()
        if (len(payload) != item['bytes'] or len(payload) != item['rows'] * ROW.size
                or sha(payload) != item['sha256']):
            raise ValueError('DAY source archive hash/size differs')
        for market, code, stamp, o, h, l, c, a, v in ROW.iter_unpack(payload):
            if stamp != epoch(item['day']):
                raise ValueError('Archive timestamp does not match declared day')
            identity = market.decode('ascii') + code.decode('ascii')
            if identity in SYMBOLS:
                selected.append(dict(zip(FIELDS, (identity[:2], identity[2:], stamp, o, h, l, c, a, v))))
        evidence.append(dict(file=str(path), sha256=sha(payload), bytes=len(payload)))
    if output is not None:
        (output / 'source-switch.json').write_bytes(receipt_raw)
        (output / 'source-plan.json').write_bytes(raw)
        save(output / 'source-archives.json', evidence)
    return normalize_db(selected)


class ReadOnlyDB:
    def __init__(self, auth):
        self.auth = auth
        endpoint = urllib.parse.urlsplit(auth['url'])
        if (endpoint.scheme not in ('http', 'https') or endpoint.hostname not in ('localhost', '127.0.0.1', '::1')
                or endpoint.username or endpoint.password or endpoint.query or endpoint.fragment):
            raise ValueError('Expected local ClickHouse endpoint')

    def rows(self, sql):
        if not sql.startswith('SELECT ') or ';' in sql:
            raise ValueError('Only a single SELECT is permitted')
        settings = dict(readonly=1, max_threads=2, max_execution_time=45,
                        max_memory_usage=268435456, max_rows_to_read=2000000,
                        max_result_rows=100, result_overflow_mode='throw', wait_end_of_query=1)
        request = urllib.request.Request(self.auth['url'].rstrip('/') + '/?' + urllib.parse.urlencode(settings),
            data=(sql + ' FORMAT JSONEachRow').encode(),
            headers={'X-ClickHouse-User': self.auth['usr'], 'X-ClickHouse-Key': self.auth['pwd']})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(request, timeout=55) as response:
            return [json.loads(line) for line in response.read().decode().splitlines()]

    def baseline(self):
        rows = []
        for identity in SYMBOLS:
            rows.extend(self.rows('SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume '
                "FROM hku_data.day_k WHERE market='" + identity[:2] + "' AND code='" + identity[2:] + "' "
                "AND date>=toDateTime('2026-10-12 00:00:00','Asia/Shanghai') "
                "AND date<toDateTime('2026-10-17 00:00:00','Asia/Shanghai') ORDER BY date"))
        return normalize_db(rows)


class Transactions:
    def __init__(self, factory, log, pause=time.sleep):
        self.factory, self.log, self.pause = factory, log, pause
        self.api = None
        self.requests = 0

    def close(self):
        if self.api is not None:
            try:
                self.api.disconnect()
            except Exception:
                pass
            finally:
                self.api = None

    def page(self, market, code, offset, day):
        # Four empty observations are required; exceptions are never classified as empty.
        empty_count = 0
        for attempt in range(4):
            self.pause(0.2)
            self.requests += 1
            entry = dict(market=market, code=code, offset=offset, count=2000, day=day, attempt=attempt)
            try:
                if self.api is None:
                    self.api = self.factory()
                rows = self.api.get_history_transaction_data(market, code, offset, 2000, day)
                if not isinstance(rows, list) or len(rows) > 2000:
                    raise ValueError('Invalid transaction response')
                entry['rows'] = rows
            except Exception as exc:
                entry['error_type'] = type(exc).__name__
                self.log.write(encoded(entry).decode() + '\n')
                self.log.flush()
                self.close()
                if attempt == 3:
                    raise RuntimeError('TDX request failed after retries') from None
                continue
            self.log.write(encoded(entry).decode() + '\n')
            self.log.flush()
            if rows:
                return rows
            # Do not accept three errors followed by one empty as four empty confirmations.
            empty_count += 1
            if attempt == 3:
                if empty_count != 4:
                    raise RuntimeError('Empty response not confirmed four times')
                return []
        raise RuntimeError('Unreachable request state')

    def day(self, identity, day):
        pages, fingerprints = [], set()
        for index in range(22):
            page = self.page(1 if identity[:2] == 'SH' else 0, identity[2:], index * 2000,
                             int(day.replace('-', '')))
            if not page:
                # Offsets go backward, but each response is chronological. Do not reverse records within a page.
                return [row for part in reversed(pages) for row in part]
            if index == 21:
                raise ValueError('Transaction pagination cap exceeded')
            fingerprint = sha(encoded(page))
            if fingerprint in fingerprints:
                raise ValueError('Repeated page; pagination cannot be certified')
            fingerprints.add(fingerprint)
            pages.append(page)
        raise RuntimeError('Unreachable pagination state')


def compare(rows, reference):
    """Three predeclared diagnostic scopes, never select the best fit as truth."""
    if not rows:
        return dict(status='EMPTY_UNRESOLVED', variants={})
    parsed = []
    for index, row in enumerate(rows):
        clock = row.get('time', '')
        if not isinstance(clock, str) or not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d', clock):
            raise ValueError('Invalid transaction minute')
        p, v = number(row['price']), number(row['vol'])
        direction = number(row['buyorsell'])
        if p <= 0 or v < 0 or v != int(v) or v >= 2**31 or direction != int(direction):
            raise ValueError('Invalid price/quantity/direction; no automatic correction')
        parsed.append((index, clock, p, v, int(direction)))
    if any(a[1] > b[1] for a, b in zip(parsed, parsed[1:])):
        raise ValueError('Source page order is not chronological')
    baseline = {k: number(reference[k]) / 1000 for k in (*OHLC, 'volume')}
    baseline['amount'] = number(reference['amount'])
    variants = {}
    for variant in VARIANTS:
        selected = [r for r in parsed if variant == 'ALL_RECORDS' or
                    (r[3] > 0 and (variant == 'POSITIVE_VOLUME' or
                     '09:25' <= r[1] <= '11:30' or '13:00' <= r[1] <= '15:00'))]
        if not selected:
            variants[variant] = dict(status='NO_SELECTED_RECORDS', rows=0)
            continue
        values = dict(open=selected[0][2], high=max(r[2] for r in selected),
                      low=min(r[2] for r in selected), close=selected[-1][2],
                      volume=sum(r[3] for r in selected))
        diffs = {k: str(values[k] - baseline[k]) for k in values}
        # This proxy is never counted as a reconstructed or certified amount.
        proxy = sum(r[2] * r[3] * 100 for r in selected)
        variants[variant] = dict(status='DIAGNOSTIC_ONLY', rows=len(selected), excluded_rows=len(parsed)-len(selected),
            excluded_raw_volume=str(sum(r[3] for r in parsed)-values['volume']),
            values={k: str(v) for k, v in values.items()}, difference=diffs,
            ohlc_equal=all(values[k] == baseline[k] for k in OHLC),
            volume_equal_under_same_raw_unit_hypothesis=values['volume'] == baseline['volume'],
            amount_proxy_assuming_100_shares=str(proxy), amount_proxy_minus_db=str(proxy-baseline['amount']),
            first_source_index=selected[0][0], last_source_index=selected[-1][0],
            positive_unknown_direction_rows=sum(r[3] > 0 and r[4] not in (0, 1, 2) for r in selected))
    minute_counts = Counter(r[1] for r in parsed)
    return dict(status='COMPARED_NOT_CERTIFIED', baseline={k: str(v) for k, v in baseline.items()},
        rows=len(rows), zero_volume_rows=sum(r[3] == 0 for r in parsed),
        direction_counts=dict(Counter(str(r[4]) for r in parsed)), minute_counts=dict(sorted(minute_counts.items())),
        duplicate_record_excess=sum(n-1 for n in Counter(encoded(r) for r in rows).values()), variants=variants)


def write_csv(path, results):
    columns = ['identity', 'day', 'stable', 'variant', 'rows', 'ohlc_equal', 'volume_equal',
               *('diff_' + k for k in (*OHLC, 'volume')), 'amount_proxy_minus_db']
    with path.open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        for result in results:
            for name, detail in result.get('comparison', {}).get('variants', {}).items():
                writer.writerow(dict(identity=result['identity'], day=result['day'], stable=result['stable'],
                    variant=name, rows=detail['rows'], ohlc_equal=detail.get('ohlc_equal'),
                    volume_equal=detail.get('volume_equal_under_same_raw_unit_hypothesis'),
                    **{'diff_'+k: v for k, v in detail.get('difference', {}).items()},
                    amount_proxy_minus_db=detail.get('amount_proxy_minus_db')))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path('/data/projects/test_home/data-platform'))
    parser.add_argument('--host', default='180.101.48.170')
    args = parser.parse_args()
    ipaddress.ip_address(args.host)
    os.umask(0o022)
    root = args.root.resolve()
    parent = root / 'artifacts/historical/hikyuu/trans_day_reconstruction_20261030'
    parent.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    output.chmod(0o755)
    (output / 'probe.py').write_bytes(Path(__file__).read_bytes())
    print('REPORT_DIRECTORY=' + str(output), flush=True)
    report = dict(status='STARTED', production_writes=False, certified_exact_source=False,
                  report_directory=str(output), planned_sessions=len(SYMBOLS)*len(DAYS))
    reader, results = None, []
    try:
        sys.path.insert(0, str(root / 'historical/hikyuu/migration'))
        from hikyuu_clickhouse_auth import load_auth
        db = ReadOnlyDB(load_auth())
        archive = archive_baseline(root, output)
        baseline = db.baseline()
        save(output / 'database-baseline.json', baseline)
        save(output / 'archive-selected.json', archive)
        if baseline != archive:
            raise ValueError('Current database differs from pinned TDX archives; baseline not replaced')
        from pytdx.hq import TdxHq_API
        import pytdx
        from importlib.metadata import version, packages_distributions, PackageNotFoundError
        distributions = {}
        for name in packages_distributions().get('pytdx', ['pytdx']):
            try:
                distributions[name] = version(name)
            except PackageNotFoundError:
                distributions[name] = 'METADATA_UNAVAILABLE'
        sources = {}
        for module in ('pytdx.hq', 'pytdx.helper', 'pytdx.base_socket_client',
                       'pytdx.parser.get_history_transaction_data'):
            path = Path(importlib.util.find_spec(module).origin)
            raw = path.read_bytes()
            filename = module.replace('.', '_') + '.py'
            (output / filename).write_bytes(raw)
            sources[module] = dict(path=str(path), sha256=sha(raw))
        save(output / 'plan.json', dict(symbols=SYMBOLS, days=DAYS, host=args.host, port=7709,
            pytdx_distributions=distributions, pytdx_location=str(pytdx.__file__), sources=sources,
            script_sha256=sha(Path(__file__).read_bytes()), baseline_sha256=sha(encoded(baseline)),
            source_plan_sha256=PLAN_SHA, variants=VARIANTS,
            rules='Fixed before capture. ALL; positive volume; positive volume in 09:25-11:30 or 13:00-15:00. '
                  'Scopes are hypotheses, not confirmed trade semantics. Same-minute source order retained. '
                  'DB prices/volume divided by 1000; raw-volume equivalence remains a hypothesis. '
                  'Amount is a proxy only. No price rounding, fill, deduplication or best-fit selection.'))

        def factory():
            api = TdxHq_API(raise_exception=True, auto_retry=False)
            try:
                if not api.connect(args.host, 7709, time_out=5):
                    raise ConnectionError('TDX connection failed')
            except Exception:
                api.disconnect()
                raise
            return api

        references = {(r['market']+r['code'], r['date']): r for r in baseline}
        with gzip.open(output / 'requests.jsonl.gz', 'wt', encoding='utf-8') as log:
            reader = Transactions(factory, log)
            for identity in SYMBOLS:
                for day in DAYS:
                    result = dict(identity=identity, day=day, stable=False)
                    try:
                        captures = []
                        for repeat in range(2):
                            rows = reader.day(identity, day)
                            payload = gzip.compress(encoded(rows), mtime=0)
                            name = f'{identity}-{day}-{repeat+1}.json.gz'
                            (output / name).write_bytes(payload)
                            captures.append(rows)
                            result.setdefault('captures', []).append(dict(file=name, sha256=sha(payload), rows=len(rows)))
                        result['stable'] = captures[0] == captures[1]
                        result['comparison'] = compare(captures[0], references[identity, epoch(day)])
                        result['status'] = result['comparison']['status'] if result['stable'] else 'SOURCE_CHANGED'
                    except Exception as exc:
                        result.update(status='ERROR', error_type=type(exc).__name__)
                        # Known local diagnostic messages contain no connection credentials.
                        if type(exc) in (ValueError, RuntimeError):
                            result['error'] = str(exc)
                    results.append(result)
                    save(output / (identity + '-' + day + '-comparison.json'), result)
                    print(json.dumps(dict(identity=identity, day=day, status=result['status'], stable=result['stable'])), flush=True)
                    if sum(r['status'] == 'ERROR' for r in results) >= 3:
                        raise RuntimeError('Stopped after three failed sessions')
        after = db.baseline()
        save(output / 'database-after.json', after)
        if after != baseline:
            raise ValueError('Database baseline changed during capture')
        if archive_baseline(root) != archive:
            raise ValueError('Source archive changed during capture')
        eligible = [r for r in results if r['stable'] and r['status'] == 'COMPARED_NOT_CERTIFIED']
        summary = {}
        for variant in VARIANTS:
            details = [r['comparison']['variants'][variant] for r in eligible]
            summary[variant] = dict(eligible_sessions=len(details),
                ohlc_equal=sum(d.get('ohlc_equal', False) for d in details),
                ohlcv_equal_under_unit_hypothesis=sum(d.get('ohlc_equal', False) and
                    d.get('volume_equal_under_same_raw_unit_hypothesis', False) for d in details))
        report.update(status='COMPARISON_COMPLETE' if len(eligible) == report['planned_sessions'] else 'COMPARISON_INCOMPLETE',
                      summary=summary, baseline_unchanged=True,
                      limitations='Equality is sample/scenario numeric equality, not verified trade semantics or L2 completeness. '
                      'Amount not reconstructed. No minute-bar or 2020-history accuracy certification.')
    except Exception as exc:
        report.update(status='STOPPED', error_type=type(exc).__name__)
        if type(exc) in (ValueError, RuntimeError):
            report['error'] = str(exc)
    finally:
        if reader is not None:
            reader.close()
            report['requests'] = reader.requests
        report['completed_sessions'] = len(results)
        report['session_statuses'] = dict(Counter(r['status'] for r in results))
        save(output / 'results.json', results)
        write_csv(output / 'comparison.csv', results)
        report['files'] = {p.name: sha(p.read_bytes()) for p in output.iterdir() if p.is_file() and p.name != 'report.json'}
        save(output / 'report.json', report)
        print(json.dumps({k: v for k, v in report.items() if k != 'files'}, ensure_ascii=False, indent=2), flush=True)
    return 0 if report['status'] == 'COMPARISON_COMPLETE' else 2


if __name__ == '__main__':
    sys.exit(main())
