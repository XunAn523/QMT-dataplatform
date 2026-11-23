"""Run installed Hikyuu weight conversion into a read-only sink and compare target."""
import argparse
import hashlib
import ipaddress
import json
import math
from pathlib import Path
import subprocess
import tempfile
import time
from types import SimpleNamespace

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON
from reviewed_weight_rules import correct, rule_hash, RULE_VERSION


OFFICIAL_SHA256 = '5d506a95899550e049472a12e676ed7896336f1cb4dfdd842fff6262aaa29fec'
FIELDS = ('market', 'code', 'date', 'countAsGift', 'countForSell',
          'priceForSell', 'bonus', 'countOfIncreasement', 'totalCount',
          'freeCount', 'suogu')
DEFAULT_TDX_HOST = '180.101.48.170'


class ReadOnlySink:
    def __init__(self, db):
        self.db = db
        self.records = []
        self.stock_queries = 0
        self.weight_queries = 0

    def query(self, sql):
        sql = sql.strip()
        if not sql.lower().startswith('select '):
            raise ValueError('Official weight reader issued a non-SELECT query')
        normalized = sql.lower().replace('`', '')
        if 'from hku_base.stock ' in normalized:
            self.stock_queries += 1
            rows = self.db.rows('SELECT ' + sql[7:])
            return SimpleNamespace(result_rows=[tuple(row.values()) for row in rows])
        if 'from hku_base.stkweight ' in normalized:
            # An empty last-row response makes the official function collect
            # full TDX history. No production record is modified or hidden.
            self.weight_queries += 1
            return SimpleNamespace(result_rows=[])
        raise ValueError('Official weight reader queried an unexpected table')

    def command(self, sql):
        raise ValueError('Official weight reader attempted a database command: ' + sql[:50])

    def create_insert_context(self, *, table, database, column_names, data, **kwargs):
        if (database, table) != ('hku_base', 'stkweight') or tuple(column_names) != FIELDS or kwargs:
            raise ValueError('Official weight reader targeted an unexpected table or columns')
        return SimpleNamespace(data=list(data))

    def insert(self, *, context):
        self.records.extend(context.data)


class UnavailableWeightConnection:
    def get_xdxr_info(self, *args):
        raise ConnectionError('Initial TDX weight connection unavailable')

    def disconnect(self):
        pass


class ProgressAPI:
    def __init__(self, api, reconnect=None, *, isolate_failures=False):
        self.api = api
        self.reconnect = reconnect
        self.calls = 0
        self.nonempty = 0
        self.attempts = 0
        self.retries = 0
        self.source_failures = []
        self.source_exhausted = False
        self.exhausted_failures = []
        self.isolate_failures = isolate_failures
        self.needs_reconnect = False
        self.failure_streak = {}

    def get_xdxr_info(self, *args):
        if self.isolate_failures and self.failure_streak.get(args[0], 0) >= 3:
            self.calls += 1
            self.exhausted_failures.append(dict(requested_market=args[0], requested_code=args[1],
                                                attempts=0, error_type='CIRCUIT_OPEN'))
            return None
        for attempt in range(3):
            self.attempts += 1
            try:
                if attempt or self.needs_reconnect:
                    self.retries += 1
                    self.api = self.reconnect()
                    self.needs_reconnect = False
                rows = self.api.get_xdxr_info(*args)
                if rows is None:
                    raise ConnectionError('TDX weight response missing')
                if not isinstance(rows, list):
                    raise ValueError('Unexpected TDX weight response type')
                self.failure_streak[args[0]] = 0
                break
            except (TimeoutError, ConnectionError) as exc:
                self.source_failures.append(dict(requested_market=args[0], requested_code=args[1],
                    attempt=attempt + 1, error_type=type(exc).__name__))
                # Retire the socket before retrying; a late packet must not be
                # consumed as the next security's response.
                try:
                    self.api.disconnect()
                except OSError:
                    pass
                if self.reconnect is None or attempt == 2:
                    self.source_exhausted = True
                    self.exhausted_failures.append(dict(
                        requested_market=args[0], requested_code=args[1],
                        attempts=attempt + 1, error_type=type(exc).__name__))
                    if self.isolate_failures and self.reconnect is not None:
                        self.calls += 1
                        self.needs_reconnect = True
                        self.failure_streak[args[0]] = self.failure_streak.get(args[0], 0) + 1
                        return None
                    raise
                time.sleep(.2 * (attempt + 1))
        self.calls += 1
        self.nonempty += bool(rows)
        if self.calls % 500 == 0:
            print('TDX weight requests:', self.calls, 'nonempty:', self.nonempty, flush=True)
        return rows


def normalize_source(records, market):
    result = {}
    for item in records:
        if len(item) != len(FIELDS):
            raise ValueError('Official weight row width changed')
        row = dict(zip(FIELDS, item))
        key = (row['market'], row['code'], int(row['date']))
        if key[0] != market or key in result:
            raise ValueError('Unexpected or duplicate official weight identity: ' + str(key))
        if any(not math.isfinite(float(row[field])) for field in FIELDS[3:]):
            raise ValueError('Non-finite official weight value: ' + str(key))
        result[key] = row
    return result


def target_rows(db, market, batch_size=10000):
    result = {}
    cursor_code, cursor_date = '000000', 0
    while True:
        sql = (f"SELECT {','.join(FIELDS)} FROM hku_base.stkweight "
               f"WHERE market='{market}' AND (code,date)>('{cursor_code}',{cursor_date}) "
               f'ORDER BY code,date LIMIT {batch_size}')
        rows = db.rows(sql)
        for row in rows:
            key = (row['market'], row['code'], int(row['date']))
            if key in result:
                raise ValueError('Duplicate target weight identity: ' + str(key))
            result[key] = row
        if not rows or len(rows) < batch_size:
            break
        cursor_code, cursor_date = rows[-1]['code'], int(rows[-1]['date'])
    return result


def compare(source, target):
    missing = sorted(source.keys() - target.keys())
    extra = sorted(target.keys() - source.keys())
    changed = []
    for key in sorted(source.keys() & target.keys()):
        if any(float(source[key][field]) != float(target[key][field]) for field in FIELDS[3:]):
            changed.append(key)
    return dict(source_rows=len(source), target_rows=len(target),
                missing_target_rows=len(missing), extra_target_rows=len(extra),
                changed_value_rows=len(changed), missing_examples=missing[:20],
                extra_examples=extra[:20], changed_examples=changed[:20])


def jsonl(rows):
    return ''.join(json.dumps(row, ensure_ascii=False, sort_keys=True,
                              allow_nan=False) + '\n' for row in rows).encode()


def fingerprint(db, market):
    columns = ','.join(FIELDS)
    return db.rows(f"SELECT count() AS rows,sum(cityHash64(tuple({columns}))) AS hash "
                   f"FROM hku_base.stkweight WHERE market='{market}'")[0]


def audit(db, market, host, port, *, isolate_failures=False):
    module = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data/pytdx_weight_to_clickhouse.py'
    digest = hashlib.sha256(module.read_bytes()).hexdigest()
    if digest != OFFICIAL_SHA256:
        raise ValueError('Installed official weight importer changed')
    root = BASE / 'official_weight_source_audit'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_' + market.lower() + '_', dir=root))
    report = dict(status='AUDIT_RUNNING_NO_WRITES', production_writes=False,
                  market=market, tdx_host=host, tdx_port=port,
                  official_module_sha256=digest, report_directory=str(output))
    durable_json(output / 'report.json', report)
    wrapper = None
    try:
        before = fingerprint(db, market)
        stock_before = db.rows(f"SELECT code FROM hku_base.stock WHERE market='{market}' ORDER BY code")
        from pytdx.hq import TdxHq_API
        from hikyuu.data.pytdx_weight_to_clickhouse import pytdx_import_weight_to_clickhouse
        def connect():
            client = TdxHq_API()
            try:
                if not client.connect(host, port, time_out=5):
                    raise ConnectionError('TDX connection failed')
                return client
            except Exception:
                client.disconnect()
                raise

        try:
            api = connect()
        except (TimeoutError, ConnectionError):
            if not isolate_failures:
                raise
            api = UnavailableWeightConnection()
        try:
            wrapper = ProgressAPI(api, reconnect=connect, isolate_failures=isolate_failures)
            sink = ReadOnlySink(db)
            returned = pytdx_import_weight_to_clickhouse(wrapper, sink, market)
        finally:
            (wrapper.api if wrapper else api).disconnect()
        if wrapper.source_exhausted and not isolate_failures:
            raise ConnectionError('Official weight network retries exhausted')
        if (not isinstance(returned, int) or returned != len(sink.records)
                or sink.stock_queries != 1 or sink.weight_queries != len(stock_before)
                or wrapper.calls != len(stock_before)):
            raise ValueError('Official weight function returned inconsistent counts')
        source = normalize_source(sink.records, market)
        failed_codes = [item['requested_code'] for item in wrapper.exhausted_failures]
        stock_codes = {str(row['code']) for row in stock_before}
        if (len(failed_codes) != len(set(failed_codes)) or not set(failed_codes) <= stock_codes
                or any(key[1] in failed_codes for key in source)):
            raise ValueError('Weight source failures conflict with stock identities')
        raw_payload = jsonl([source[key] for key in sorted(source)])
        raw_file = output / 'raw-official-source.jsonl'
        raw_file.write_bytes(raw_payload)
        effective = {key: correct(row) for key, row in source.items()}
        corrections = [dict(key=list(key), before=source[key], after=effective[key])
                       for key in source if source[key] != effective[key]]
        report.update(raw_source_file=str(raw_file), raw_source_sha256=hashlib.sha256(raw_payload).hexdigest(),
                      weight_rule_version=RULE_VERSION, weight_rule_sha256=rule_hash(),
                      reviewed_corrections=corrections)
        source = effective
        target = target_rows(db, market)
        after = fingerprint(db, market)
        if before != after or db.rows(f"SELECT code FROM hku_base.stock WHERE market='{market}' ORDER BY code") != stock_before:
            raise ValueError('Target weights or stock directory changed during crawl')
        result = compare(source, target)
        if int(after['rows']) != len(target):
            raise ValueError('Target weight page count differs from aggregate count')
        source_keys = sorted(source)
        source_payload = jsonl([source[key] for key in source_keys])
        source_file = output / 'source-snapshot.jsonl'
        source_file.write_bytes(source_payload)
        missing_keys = sorted(source.keys() - target.keys())
        changed_keys = [key for key in sorted(source.keys() & target.keys())
                        if any(float(source[key][field]) != float(target[key][field])
                               for field in FIELDS[3:])]
        missing_payload = jsonl([source[key] for key in missing_keys])
        changed_payload = jsonl([source[key] for key in changed_keys])
        missing_file = output / 'missing-candidates.jsonl'
        changed_file = output / 'changed-candidates.jsonl'
        missing_file.write_bytes(missing_payload)
        changed_file.write_bytes(changed_payload)
        report.update(
            source_file=str(source_file), source_sha256=hashlib.sha256(source_payload).hexdigest(),
            candidate_rows=len(missing_keys),
            candidate_sha256=hashlib.sha256(missing_payload).hexdigest(),
            candidate_file=str(missing_file),
            changed_candidate_rows=len(changed_keys),
            changed_candidate_sha256=hashlib.sha256(changed_payload).hexdigest(),
            changed_candidate_file=str(changed_file),
            changed_value_examples=[dict(
                key=list(key), source=source[key], target=target[key])
                for key in changed_keys[:3]])
        if missing_keys:
            report.update(missing_by_code=[
                dict(code=code, rows=sum(key[1] == code for key in missing_keys))
                for code in sorted({key[1] for key in missing_keys})])
        report.update(result, status='WEIGHT_PARTIAL_SOURCE_FAILURES_NO_WRITES'
                      if wrapper.exhausted_failures else 'EXACT_SOURCE_TARGET_MATCH_NO_WRITES'
                      if not (result['missing_target_rows'] or result['extra_target_rows']
                              or result['changed_value_rows']) else 'SOURCE_TARGET_GAP_REVIEW_REQUIRED',
                      source_calls=wrapper.calls, source_nonempty=wrapper.nonempty,
                      target_fingerprint=after)
    except Exception as exc:
        report.update(status='AUDIT_STOPPED_NO_WRITES', error=str(exc),
                      error_type=type(exc).__name__)
        raise
    finally:
        if wrapper is not None:
            report.update(source_calls=wrapper.calls, source_attempts=wrapper.attempts,
                          source_retries=wrapper.retries, source_failures=wrapper.source_failures,
                          exhausted_source_failures=wrapper.exhausted_failures)
        durable_json(output / 'report.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--market', choices=('SH', 'SZ', 'BJ'), required=True)
    parser.add_argument('--tdx-host', default=DEFAULT_TDX_HOST)
    parser.add_argument('--tdx-port', type=int, default=7709)
    parser.add_argument('--isolate-source-failures', action='store_true')
    args = parser.parse_args()
    ipaddress.ip_address(args.tdx_host)
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    audit(MinuteDB(auth), args.market, args.tdx_host, args.tdx_port,
          isolate_failures=args.isolate_source_failures)


if __name__ == '__main__':
    main()
