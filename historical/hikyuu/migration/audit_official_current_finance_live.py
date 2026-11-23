"""Read-only live Hikyuu current-finance source audit against ClickHouse."""
from collections import Counter
import argparse
import datetime as dt
import hashlib
import json
import math
from pathlib import Path
import subprocess
import tempfile
import time
from types import SimpleNamespace

from collect_official_current_finance import (CollectOnly, DEFAULT_TDX_HOST,
                                              OFFICIAL_SHA256, OFFICIAL_FINANCE_TYPES, ProgressAPI)
from import_current_finance import COLUMNS_SQL, TARGET_SQL
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON


class SourceSnapshotSink(CollectOnly):
    """Make the pinned importer emit all source records into memory."""

    def query(self, sql):
        if sql.lower().startswith('select updated_date from hku_base.stkfinance where market='):
            return SimpleNamespace(result_rows=[])
        return super().query(sql)


class UnavailableFinanceConnection:
    def get_finance_info(self, *args):
        raise ConnectionError('Initial TDX finance connection unavailable')

    def disconnect(self):
        pass


class IdentityProgressAPI(ProgressAPI):
    def __init__(self, api, *, max_attempts=5, retry_delay=0.2,
                 reconnect=None, isolate_failures=False):
        super().__init__(api)
        if (type(max_attempts) is not int or not 1 <= max_attempts <= 5
                or retry_delay < 0):
            raise ValueError('Invalid finance identity retry policy')
        self.identity_mismatches = []
        self.max_attempts = max_attempts
        self.retry_delay = retry_delay
        self.attempts = 0
        self.retries = 0
        self.reconnect = reconnect
        self.reconnects = 0
        self.source_failures = []
        self.isolate_failures = isolate_failures
        self.needs_reconnect = False
        self.failure_streak = {}

    def get_finance_info(self, *args):
        self.calls += 1
        if self.isolate_failures and self.failure_streak.get(args[0], 0) >= 3:
            self.source_failures.append(dict(requested_market=args[0], requested_code=args[1],
                                             attempts=0, error_type='CIRCUIT_OPEN'))
            return None
        first_mismatch = None
        result = None
        needs_reconnect = self.needs_reconnect
        for attempt in range(self.max_attempts):
            if attempt:
                self.retries += 1
            self.attempts += 1
            try:
                if needs_reconnect:
                    replacement = self.reconnect()
                    previous, self.api = self.api, replacement
                    self.reconnects += 1
                    needs_reconnect = False
                    self.needs_reconnect = False
                    disconnect = getattr(previous, 'disconnect', None)
                    if disconnect is not None:
                        try:
                            disconnect()
                        except (TimeoutError, ConnectionError):
                            pass  # The failed socket is already replaced.
                candidate = self.api.get_finance_info(*args)
                self.failure_streak[args[0]] = 0
            except (TimeoutError, ConnectionError) as exc:
                # Retry this read only on a fresh socket: a timed-out response
                # must never be consumed as the next security's payload.
                if self.reconnect is None or attempt + 1 == self.max_attempts:
                    self.source_failures.append(dict(
                        requested_market=args[0], requested_code=args[1],
                        attempts=attempt + 1, error_type=type(exc).__name__))
                    if self.isolate_failures and self.reconnect is not None:
                        self.needs_reconnect = True
                        self.failure_streak[args[0]] = self.failure_streak.get(args[0], 0) + 1
                        return None
                    raise
                needs_reconnect = True
                time.sleep(self.retry_delay * (attempt + 1))
                continue
            if candidate is None:
                if first_mismatch is None:
                    break
            elif candidate.get('code') == args[1]:
                result = candidate
                break
            else:
                if first_mismatch is None:
                    first_mismatch = candidate
                result = candidate
            if attempt + 1 < self.max_attempts:
                if attempt == 1 and self.reconnect is not None:
                    needs_reconnect = True
                time.sleep(self.retry_delay * (attempt + 1))
        if result is None and first_mismatch is not None:
            result = first_mismatch
        self.nonempty += result is not None
        if self.calls % 500 == 0:
            print('TDX finance requests:', self.calls,
                  'attempts:', self.attempts,
                  'nonempty:', self.nonempty, flush=True)
        if result is not None and result.get('code') != args[1]:
            self.identity_mismatches.append(dict(requested_market=args[0],
                                                 requested_code=args[1],
                                                 returned_code=result.get('code'),
                                                 attempts=self.max_attempts))
        return result


def validate_identity_mismatches(mismatches, stocks, target=()):
    """Hold reviewed NUL responses without replacing verified live values."""
    market_names = {0: 'SZ', 1: 'SH', 2: 'BJ'}
    stock_types = {(row['market'], row['code']): int(row['type']) for row in stocks}
    valid_target = {
        (row['market'], row['code']) for row in target
        if valid_date(int(row['updated_date']))}
    if len(stock_types) != len(stocks):
        raise ValueError('Duplicate stock-directory identity during finance audit')
    result = []
    for row in mismatches:
        market = market_names.get(row['requested_market'])
        key = (market, row['requested_code'])
        returned = row.get('returned_code')
        stock_type = stock_types.get(key)
        if (market is None or stock_type is None
                or not isinstance(returned, str) or returned.strip('\x00')
                or (stock_type != 2 and key not in valid_target)):
            raise ValueError('Unexpected official finance identity mismatch: ' + str(row))
        result.append(dict(
            market=market, code=key[1], stock_type=stock_type,
            reason=('NULL_INDEX_RESPONSE' if stock_type == 2 else
                    'NULL_SOURCE_RESPONSE_TARGET_RETAINED')))
    return result


def valid_date(value):
    try:
        date = dt.date(value // 10000, value // 100 % 100, value % 100)
    except ValueError:
        return False
    return dt.date(1900, 1, 1) <= date <= dt.date.today()


def compare_source(source, target):
    def key(row):
        return row['market'], row['code'], row['updated_date']

    source_by_key = {key(row): row for row in source}
    target_by_key = {key(row): row for row in target}
    if len(source_by_key) != len(source):
        raise ValueError('Duplicate live source finance identity')
    if len(target_by_key) != len(target):
        raise ValueError('Duplicate target finance identity')
    missing = sorted(source_by_key.keys() - target_by_key.keys())
    changed = sorted(k for k in source_by_key.keys() & target_by_key.keys()
                     if source_by_key[k] != target_by_key[k])
    extra = sorted(target_by_key.keys() - source_by_key.keys())
    missing_valid = [k for k in missing if valid_date(k[2])]
    missing_invalid = [k for k in missing if not valid_date(k[2])]
    changed_valid = [k for k in changed if valid_date(k[2])]
    changed_invalid = [k for k in changed if not valid_date(k[2])]
    return dict(source_rows=len(source), target_rows=len(target),
                exact_source_rows=len(source) - len(missing) - len(changed),
                missing_source_rows=len(missing), missing_examples=missing[:10],
                missing_valid_date_rows=len(missing_valid),
                missing_invalid_date_rows=len(missing_invalid),
                missing_invalid_date_examples=missing_invalid[:10],
                changed_source_rows=len(changed), changed_examples=changed[:10],
                changed_valid_date_rows=len(changed_valid),
                changed_valid_date_examples=changed_valid[:3],
                changed_invalid_date_rows=len(changed_invalid),
                changed_invalid_date_examples=changed_invalid[:3],
                target_only_rows=len(extra), target_only_examples=extra[:10],
                source_by_market=dict(sorted(Counter(r['market'] for r in source).items())),
                source_zero_date_rows=sum(r['updated_date'] == 0 for r in source))


def jsonl(rows):
    return ''.join(json.dumps(row, ensure_ascii=False, sort_keys=True,
                              allow_nan=False) + '\n' for row in rows).encode()


def desired_target(source, target):
    key = lambda row: (row['market'], row['code'], int(row['updated_date']))
    desired = {key(row): row for row in target}
    for row in source:
        if valid_date(int(row['updated_date'])):
            desired[key(row)] = row
    return [desired[item] for item in sorted(desired)]


def changed_value_examples(source_by_key, target_by_key, keys, columns, limit=3):
    result = []
    for key in keys[:limit]:
        differences = [dict(field=name, target=target_by_key[key][name],
                            source=source_by_key[key][name])
                       for name in columns
                       if source_by_key[key][name] != target_by_key[key][name]]
        result.append(dict(market=key[0], code=key[1], updated_date=key[2],
                           changed_fields=len(differences),
                           difference_examples=differences[:3]))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--isolate-source-failures', action='store_true')
    args = parser.parse_args()
    module = (Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/'
              'hikyuu/data/pytdx_finance_to_clickhouse.py')
    if hashlib.sha256(module.read_bytes()).hexdigest() != OFFICIAL_SHA256:
        raise ValueError('Installed official current-finance importer changed')
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER],
                                              text=True))
    db = MinuteDB(auth)
    column_rows = db.rows(COLUMNS_SQL)
    columns = [row['name'] for row in column_rows]
    if len(columns) != 37:
        raise ValueError('Current-finance target columns changed')
    before = db.rows(TARGET_SQL)
    stocks = db.rows('SELECT market,code,type,valid FROM hku_base.stock ORDER BY market,code')
    root = BASE / 'official_current_finance_live_audit'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report = dict(status='STARTED_NO_WRITES', production_writes=False,
                  report_directory=str(output), tdx_host=DEFAULT_TDX_HOST,
                  tdx_port=7709, official_module_sha256=OFFICIAL_SHA256,
                  columns=columns)
    durable_json(output / 'report.json', report)
    wrapper = None
    try:
        from pytdx.hq import TdxHq_API
        from hikyuu.data.pytdx_finance_to_clickhouse import pytdx_import_finance_to_clickhouse

        def connect_api():
            value = TdxHq_API()
            if not value.connect(DEFAULT_TDX_HOST, 7709, time_out=5):
                raise ConnectionError('TDX connection failed')
            return value

        try:
            api = connect_api()
        except (TimeoutError, ConnectionError):
            if not args.isolate_source_failures:
                raise
            api = UnavailableFinanceConnection()
        try:
            wrapper = IdentityProgressAPI(api, reconnect=connect_api,
                                          isolate_failures=args.isolate_source_failures)
            sink = SourceSnapshotSink(db)
            results = []
            for market in ('SH', 'SZ', 'BJ'):
                results.append(pytdx_import_finance_to_clickhouse(sink, wrapper, market))
        finally:
            try:
                (wrapper.api if wrapper is not None else api).disconnect()
            except (OSError, TimeoutError, ConnectionError):
                pass  # A closing socket must not mask the actual audit result.
        source = [dict(zip(columns, item)) for item in sink.records]
        wrong_width = sum(len(item) != len(columns) for item in sink.records)
        report.update(source_rows_captured=len(source), market_result_counts=results,
                      source_calls=wrapper.calls, source_nonempty=wrapper.nonempty,
                      source_attempts=wrapper.attempts,
                      source_retries=wrapper.retries,
                      source_reconnects=wrapper.reconnects,
                      source_identity_mismatches=len(wrapper.identity_mismatches),
                      source_failures=wrapper.source_failures,
                      expected_width=len(columns), wrong_width_rows=wrong_width,
                      first_row_width=len(sink.records[0]) if sink.records else None)
        if wrapper.source_failures and not args.isolate_source_failures:
            raise ConnectionError('Official finance network retries exhausted: '
                                  + json.dumps(wrapper.source_failures, ensure_ascii=False))
        if wrapper.source_failures:
            held = {(dict(SZ=0, SH=1, BJ=2)[row['market']], row['code']) for row in stocks
                    if row['market'] in ('SZ', 'SH', 'BJ')}
            failed = [(row['requested_market'], row['requested_code'])
                      for row in wrapper.source_failures]
            captured = {(dict(SZ=0, SH=1, BJ=2)[row['market']], row['code']) for row in source}
            if len(failed) != len(set(failed)) or not set(failed) <= held or set(failed) & captured:
                raise ValueError('Finance source failures conflict with captured stock identities')
        expected = {market: sum(row['market'] == market and int(row['valid']) == 1
                                and int(row['type']) in OFFICIAL_FINANCE_TYPES for row in stocks)
                    for market in ('SH', 'SZ', 'BJ')}
        numeric = {'SH': 1, 'SZ': 0, 'BJ': 2}
        fully_failed = {market for market in expected if expected[market] > 0
                        and sum(item['requested_market'] == numeric[market]
                                for item in wrapper.source_failures) == expected[market]}
        if ((not source and not wrapper.source_failures) or len(results) != 3
                or any(len(item) != len(columns) for item in sink.records)
                or any(type(n) is not int or n < 0 or
                       (n == 0 and expected[market] > 0 and market not in fully_failed)
                       for market, n in zip(('SH', 'SZ', 'BJ'), results))
                or sum(results) != len(source)
                or wrapper.nonempty - len(source) != len(wrapper.identity_mismatches)):
            raise ValueError('Live official finance source count or row width changed')
        if any(isinstance(value, float) and not math.isfinite(value)
               for row in source for value in row.values()):
            raise ValueError('Live official finance source contains non-finite value')
        held_identity_mismatches = validate_identity_mismatches(
            wrapper.identity_mismatches, stocks, before)
        if db.rows(TARGET_SQL) != before or db.rows(COLUMNS_SQL) != column_rows:
            raise ValueError('Current-finance target changed during source crawl')
        if db.rows('SELECT market,code,type,valid FROM hku_base.stock ORDER BY market,code') != stocks:
            raise ValueError('Stock directory changed during source crawl')
        comparison = compare_source(source, before)
        key = lambda row: (row['market'], row['code'], int(row['updated_date']))
        source_by_key = {key(row): row for row in source}
        target_by_key = {key(row): row for row in before}
        missing_valid = sorted(item for item in source_by_key.keys() - target_by_key.keys()
                               if valid_date(item[2]))
        changed_valid = sorted(item for item in source_by_key.keys() & target_by_key.keys()
                               if valid_date(item[2])
                               and source_by_key[item] != target_by_key[item])
        missing_candidates = [source_by_key[item] for item in missing_valid]
        changed_candidates = [source_by_key[item] for item in changed_valid]
        candidates = [source_by_key[item] for item in sorted(missing_valid + changed_valid)]
        source_payload = jsonl(sorted(source, key=key))
        missing_payload = jsonl(missing_candidates)
        changed_payload = jsonl(changed_candidates)
        candidate_payload = jsonl(candidates)
        desired = desired_target(source, before)
        desired_payload = jsonl(desired)
        source_file = output / 'source-snapshot.jsonl'
        missing_file = output / 'missing-valid-candidates.jsonl'
        changed_file = output / 'changed-valid-candidates.jsonl'
        candidate_file = output / 'valid-delta-candidates.jsonl'
        desired_file = output / 'desired-target.jsonl'
        source_file.write_bytes(source_payload)
        missing_file.write_bytes(missing_payload)
        changed_file.write_bytes(changed_payload)
        candidate_file.write_bytes(candidate_payload)
        desired_file.write_bytes(desired_payload)
        report.update(comparison, source_calls=wrapper.calls,
                      source_nonempty=wrapper.nonempty,
                      source_attempts=wrapper.attempts,
                      source_retries=wrapper.retries,
                      source_reconnects=wrapper.reconnects,
                      held_identity_mismatch_rows=len(held_identity_mismatches),
                      source_identity_mismatch_examples=held_identity_mismatches[:3],
                      source_file=str(source_file),
                      source_sha256=hashlib.sha256(source_payload).hexdigest(),
                      missing_valid_candidate_rows=len(missing_candidates),
                      missing_valid_candidate_sha256=hashlib.sha256(
                          missing_payload).hexdigest(),
                      missing_valid_candidate_file=str(missing_file),
                      changed_valid_candidate_rows=len(changed_candidates),
                      changed_valid_candidate_sha256=hashlib.sha256(
                          changed_payload).hexdigest(),
                      changed_valid_candidate_file=str(changed_file),
                      changed_valid_value_examples=changed_value_examples(
                          source_by_key, target_by_key, changed_valid, columns),
                      valid_delta_rows=len(candidates),
                      valid_delta_sha256=hashlib.sha256(candidate_payload).hexdigest(),
                      valid_delta_file=str(candidate_file),
                      desired_target_rows=len(desired),
                      desired_target_sha256=hashlib.sha256(desired_payload).hexdigest(),
                      desired_target_file=str(desired_file),
                      held_source_failures=len(wrapper.source_failures),
                      status=('LIVE_PARTIAL_SOURCE_FAILURES_NO_WRITES' if wrapper.source_failures
                              else 'LIVE_SOURCE_TARGET_EXACT_COVERAGE_NO_WRITES'
                              if not comparison['missing_source_rows']
                              and not comparison['changed_source_rows']
                              else 'LIVE_VALID_DATE_COVERAGE_VERIFIED_INVALID_DATE_HELD'
                              if not comparison['missing_valid_date_rows']
                              and not comparison['changed_valid_date_rows']
                              else 'LIVE_SOURCE_TARGET_GAP_REVIEW_REQUIRED'))
    except Exception as exc:
        report.update(status='LIVE_AUDIT_STOPPED_NO_WRITES', error=str(exc),
                      error_type=type(exc).__name__)
        raise
    finally:
        if wrapper is not None:
            report.update(source_calls=wrapper.calls, source_attempts=wrapper.attempts,
                          source_retries=wrapper.retries, source_failures=wrapper.source_failures)
        durable_json(output / 'report.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
