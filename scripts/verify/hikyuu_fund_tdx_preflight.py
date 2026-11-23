"""Read-only fund scope, live coverage and native TDX depth checks.

This is evidence collection, not an import plan. Empty BJ directory output
never proves that Beijing has no exchange-traded funds. No production module,
timer, table, security identity or K-line value is changed by this script.
"""
from collections import Counter
import codecs
import datetime as dt
import json
from pathlib import Path
import re
import subprocess
import struct
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))

from audit_official_directory_sources import normalize_records
from hikyuu_clickhouse_auth import load_auth
from hikyuu_daily_incremental import (
    bar_stamp, durable_json, enabled_periods, encode_index_bar,
    load_registry, sha256_file, stamp_day)
from import_first_minute_day import MinuteDB
from prepare_hikyuu_direct_tdx_backfill import (
    START, completed_through, encode_source_bar, official_module_hash)
from prepare_official_fund_gap import classify
from probe_hikyuu_tdx_period_depth import probe_depth
from probe_index_kline_feasibility import HOST, MARKETS, PORT
from test_qmt_isolated import BASE


MARKET_NAMES = ('SH', 'SZ', 'BJ')
CONTROL = BASE / 'fund_tdx_preflight_20261021'
WORKER = r'''
import json, sys
from pathlib import Path
from hikyuu.data.common import get_fund_code_name_list
result = {'markets': {}, 'errors': {}}
for market in ('SH', 'SZ', 'BJ'):
    try:
        result['markets'][market] = get_fund_code_name_list(market)
    except Exception as exc:
        result['errors'][market] = type(exc).__name__ + ': ' + str(exc)[:300]
Path(sys.argv[1]).write_text(json.dumps(result, ensure_ascii=False, allow_nan=False), encoding='utf-8')
'''


def collect_directory(output):
    destination = output / 'official-fund-directory.json'
    with (output / 'official-directory.log').open('w', encoding='utf-8') as log:
        try:
            result = subprocess.run([sys.executable, '-c', WORKER, str(destination)],
                                    stdout=log, stderr=subprocess.STDOUT, timeout=300)
        except subprocess.TimeoutExpired:
            raise ValueError('Official fund directory exceeded 300s; see official-directory.log') from None
    if result.returncode or not destination.is_file():
        raise ValueError('Official fund directory collection failed; see official-directory.log')
    raw = json.loads(destination.read_text(encoding='utf-8'))
    normalized = {}
    for market in MARKET_NAMES:
        if market in raw['errors']:
            if market != 'BJ':
                raise ValueError('Official fund directory unavailable: ' + market)
            normalized[market] = {}
            continue
        try:
            values, held = normalize_records('fund', market, raw['markets'].get(market))
        except ValueError as exc:
            if market != 'BJ':
                raise
            raw['errors'][market] = str(exc)[:300]
            normalized[market] = {}
            continue
        if held or (market != 'BJ' and not values):
            raise ValueError('Official fund directory is empty or held: ' + market)
        normalized[market] = values
    return normalized, raw['errors']


def classify_scope(stocks, rules, sources):
    target = {}
    for row in stocks:
        key = (str(row['market']), str(row['code']))
        if key in target:
            raise ValueError('Duplicate Hikyuu security identity')
        target[key] = row
    keys = set().union(*(set(source) for source in sources.values()))
    keys.update(key for key, row in target.items() if int(row['type']) in (4, 5))
    result = []
    for market, code in sorted(keys):
        if market not in MARKET_NAMES or not re.fullmatch(r'[0-9]{6}', code):
            raise ValueError('Unsafe fund identity')
        row = target.get((market, code))
        official_name = sources[market].get((market, code))
        kind, issue = classify(code, market, rules)
        if row is None:
            state = 'MISSING_TARGET'
        elif int(row['type']) not in (4, 5):
            state = 'WRONG_TARGET_TYPE'
        elif issue or kind != int(row['type']):
            state = 'PREFIX_RULE_REVIEW'
        elif not official_name:
            state = 'TARGET_ONLY_REVIEW'
        elif int(row['valid']) != 1:
            state = 'INACTIVE_TARGET_REVIEW'
        elif row['name'] != official_name:
            state = 'NAME_CHANGE_REVIEW'
        else:
            state = 'MATCHED'
        result.append(dict(market=market, code=code,
                           name=official_name or row['name'],
                           target_type=int(row['type']) if row else None,
                           target_start_date=row.get('startDate') if row else None,
                           official_present=bool(official_name), state=state))
    return result


def target_inventory(db, periods):
    result = {}
    for period in periods:
        table = period['target_table']
        values = []
        for market in MARKET_NAMES:
            sql = (
                'SELECT count() AS rows,minOrNull(date) AS first,maxOrNull(date) AS last '
                'FROM hku_data.' + table + " PREWHERE market='" + market
                + "' AND code IN (SELECT code FROM hku_base.stock WHERE market='"
                + market + "' AND type IN (4,5))")
            options = ({'target_scan': True} if table in ('min_k', 'min5_k')
                       else {'max_rows_to_read': 50000000})
            rows = db.rows(sql, **options)
            if len(rows) != 1:
                raise ValueError('Unexpected fund target summary')
            values.append(dict(market=market, **rows[0]))
        result[period['name']] = values
    return result


def decode_catalog_page(payload):
    """Keep a GBK name's incomplete final byte; reject interior corruption.

    TDX names occupy eight wire bytes, so an ASCII/CJK combination may end
    halfway through a character. Only the display-name prefix is decoded;
    original name and record bytes remain available for review.
    """
    if len(payload) < 2:
        raise ValueError('Short TDX directory header')
    count = struct.unpack_from('<H', payload)[0]
    if count > 1000 or len(payload) != 2 + 29 * count:
        raise ValueError('TDX directory payload length mismatch')
    result = []
    for index in range(count):
        record = bytes(payload[2 + 29*index:2 + 29*(index+1)])
        code, unit, name_raw, _, decimals, close_raw, _ = struct.unpack(
            '<6sH8s4sBI4s', record)
        decoder = codecs.getincrementaldecoder('gbk')(errors='strict')
        name = decoder.decode(name_raw.rstrip(b'\x00'), final=False)
        pending, _ = decoder.getstate()
        result.append(dict(code=code.decode('ascii'), volunit=unit,
                           decimal_point=decimals, name=name,
                           name_raw_hex=name_raw.hex(), name_pending_hex=pending.hex(),
                           pre_close_wire_uint32=close_raw, wire_record_hex=record.hex()))
    return result


class FundDirectoryAPI:
    """Reuse pytdx requests/transport without modifying the installed SDK."""
    def __init__(self, api, output):
        self.api, self.events = api, []
        self.pages = output / 'directory-pages'
        self.pages.mkdir()

    def get_security_count(self, market):
        return self.api.get_security_count(market)

    def get_security_list(self, market, offset):
        from pytdx.parser.get_security_list import GetSecurityList
        owner = self

        class DirectoryParser(GetSecurityList):
            def parseResponse(self, payload):
                (owner.pages / f'{market}-{offset}.bin').write_bytes(payload)
                rows = decode_catalog_page(payload)
                for row in rows:
                    if row['name_pending_hex']:
                        owner.events.append(dict(status='NAME_SUFFIX_TRUNCATED',
                            market=market, offset=offset, code=row['code'],
                            name_raw_hex=row['name_raw_hex'],
                            name_pending_hex=row['name_pending_hex']))
                return rows

        command = DirectoryParser(self.api.client, lock=self.api.lock)
        command.setParams(market, offset)
        try:
            return command.call_api()
        except Exception as exc:
            original = getattr(exc, 'original_exception', exc)
            self.events.append(dict(status='REQUEST_FAILED', market=market, offset=offset,
                                    error_type=type(original).__name__, error=str(original)[:250]))
            raise


def _market_catalog(api, wire_market, wanted):
    count = api.get_security_count(wire_market)
    if type(count) is not int or not 0 < count <= 200000:
        raise ConnectionError(f'TDX security count unavailable or outside bound: market={wire_market}')
    seen, found = set(), {}
    offset = 0
    while offset < count:
        try:
            page = api.get_security_list(wire_market, offset)
        except Exception as exc:
            original = getattr(exc, 'original_exception', exc)
            raise ConnectionError(f'TDX directory request failed market={wire_market} '
                                  f'offset={offset} cause={type(original).__name__}: '
                                  + str(original)[:150]) from exc
        if not isinstance(page, list) or not page or len(page) > 1000:
            raise ConnectionError(f'TDX security directory page unavailable: market={wire_market} '
                                  f'offset={offset} response={type(page).__name__}')
        if offset + len(page) > count:
            raise ValueError('TDX directory page exceeds advertised count')
        for row in page:
            code = row.get('code')
            if not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}', code):
                raise ValueError('Malformed TDX security directory code')
            if code in seen:
                raise ValueError('Duplicate TDX security directory code')
            seen.add(code)
            if (wire_market, code) in wanted:
                found[(wire_market, code)] = row
        offset += len(page)
    if len(seen) != count or api.get_security_count(wire_market) != count:
        raise ValueError('TDX security directory changed during probe')
    return found


def tdx_catalog(api, scope):
    """Use the installed Hikyuu SH=1/SZ=0/BJ=2 mapping without market fallback."""
    wanted = {(MARKETS[row['market']], row['code']) for row in scope}
    found, statuses = {}, {}
    for market in MARKET_NAMES:
        try:
            found.update(_market_catalog(api, MARKETS[market], wanted))
            statuses[market] = 'DIRECTORY_READ'
        except Exception as exc:
            if market != 'BJ':
                raise
            statuses[market] = 'UNAVAILABLE_OR_INVALID_NOT_PROOF_OF_ABSENCE: ' + type(exc).__name__
    return found, statuses


def choose_samples(scope, catalog):
    selected = []
    preferred = {'SH': '510300', 'SZ': '159915'}
    for market in MARKET_NAMES:
        for kind in (4, 5):
            rows = [row for row in scope if row['market'] == market
                    and row['target_type'] == kind
                    and row['state'] in ('MATCHED', 'NAME_CHANGE_REVIEW')
                    and ((MARKETS[market], row['code']) in catalog or market == 'BJ')]
            rows.sort(key=lambda row: (row['code'] != preferred.get(market), row['code']))
            if rows:
                selected.append(rows[0])
    return selected


class CheckedFundAPI:
    def __init__(self, api):
        self.api = api
        self.first_pages = {}
        self.none_responses = 0

    def get_security_bars(self, category, market, code, offset, count):
        bars = self.api.get_security_bars(category, market, code, offset, count)
        if bars is None:
            # Distinguish a live endpoint's empty deep response from a lost connection.
            if not self.api.get_index_bars(9, MARKETS['SH'], '000001', 0, 1):
                raise ConnectionError('TDX sentinel unavailable after NONE response')
            self.none_responses += 1
            return []
        if not isinstance(bars, list):
            raise ValueError('Unexpected TDX fund bar response')
        if offset == 0 and count == 800:
            self.first_pages[category] = bars
        return bars


def sample_probes(api, samples, periods, through):
    result = []
    for sample in samples:
        checked = CheckedFundAPI(api)
        for period in periods:
            before = checked.none_responses
            item = dict(period=period['name'], market=sample['market'],
                        code=sample['code'], name=sample['name'])
            try:
                item.update(probe_depth(
                    checked, 'get_security_bars', sample['market'], sample['code'],
                    period['tdx_category'], period['name'] not in
                    ('DAY', 'WEEK', 'MONTH', 'QUARTER', 'YEAR'), None))
                raw = checked.first_pages.get(period['tdx_category'], [])
                stamps = [bar_stamp(period['name'], row) for row in raw]
                if stamps != sorted(set(stamps)):
                    raise ValueError('TDX fund sample page is unordered or duplicated')
                evidence = []
                for bar in reversed(raw):
                    if period['name'] == 'DAY':
                        day = stamp_day(bar_stamp('DAY', bar))
                        accepted = [day] if START <= dt.date.fromisoformat(day) <= through else []
                        encoded, issue, stamp = encode_index_bar(
                            'DAY', sample['market'], sample['code'], bar, accepted)
                    else:
                        encoded, issue, stamp = encode_source_bar(
                            period['name'], sample['market'], sample['code'], bar, through)
                    if encoded is not None or issue:
                        evidence.append(dict(raw=bar, encoded=encoded, issue=issue,
                                             native_stamp=stamp))
                    if len(evidence) == 3:
                        break
                item['encoding_samples'] = evidence
                item['encoding_status'] = 'SAMPLE_ONLY_UNIT_REVIEW_REQUIRED'
            except Exception as exc:
                item.update(status='SOURCE_ERROR', error_type=type(exc).__name__,
                            error=str(exc)[:300])
            item['none_responses_with_live_sentinel'] = checked.none_responses - before
            result.append(item)
    return result


def run(output):
    db = MinuteDB(load_auth())
    through, watermark = completed_through(db)
    module_hash = official_module_hash()
    periods = enabled_periods(load_registry())
    sources, source_errors = collect_directory(output)
    stocks = db.rows('SELECT market,code,name,type,valid,startDate,endDate '
                     'FROM hku_base.stock ORDER BY market,code')
    rules = db.rows('SELECT market,codepre,type FROM hku_base.coderuletype '
                    'ORDER BY market,length(codepre) DESC,codepre')
    scope = classify_scope(stocks, rules, sources)
    durable_json(output / 'scope.json', scope)
    existing = target_inventory(db, periods)
    durable_json(output / 'target-coverage.json', existing)
    from pytdx.hq import TdxHq_API
    api = TdxHq_API()
    if not api.connect(HOST, PORT, time_out=10):
        raise ConnectionError('Official TDX endpoint unavailable')
    try:
        directory_api = FundDirectoryAPI(api, output)
        try:
            catalog, catalog_status = tdx_catalog(directory_api, scope)
        finally:
            durable_json(output / 'tdx-directory-audit.json', directory_api.events)
        # An unsupported directory request (notably BJ) can close the socket.
        # Never reuse that connection to decide whether fund bars are available.
        api.disconnect()
        api = TdxHq_API()
        if not api.connect(HOST, PORT, time_out=10):
            raise ConnectionError('TDX reconnect for fund bar probes failed')
        matches = [dict(market=row['market'], code=row['code'],
                        tdx_metadata=catalog.get((MARKETS[row['market']], row['code'])))
                   for row in scope]
        durable_json(output / 'tdx-fund-instruments.json', matches)
        samples = choose_samples(scope, catalog)
        if not samples or any(not any(row['market'] == market for row in samples)
                              for market in ('SH', 'SZ')):
            raise ValueError('No matched TDX fund samples for both SH and SZ')
        details = sample_probes(api, samples, periods, through)
    finally:
        api.disconnect()
    durable_json(output / 'sample-details.json', details)
    metadata_changed = (db.rows(
        'SELECT market,code,name,type,valid,startDate,endDate '
        'FROM hku_base.stock ORDER BY market,code') != stocks or db.rows(
        'SELECT market,codepre,type FROM hku_base.coderuletype '
        'ORDER BY market,length(codepre) DESC,codepre') != rules)
    by_period = {}
    for period in periods:
        rows = [row for row in details if row['period'] == period['name']]
        first = [row['first'] for row in rows if row.get('first')]
        by_period[period['name']] = dict(
            statuses=dict(Counter(row['status'] for row in rows)),
            sample_first_range=[min(first), max(first)] if first else None,
            existing_fund_rows=sum(int(row['rows']) for row in existing[period['name']]))
    bj_candidates = sum(row['market'] == 'BJ' for row in scope)
    sample_metadata = []
    for sample in samples:
        metadata = catalog.get((MARKETS[sample['market']], sample['code']), {})
        sample_metadata.append(dict(
            market=sample['market'], code=sample['code'], type=sample['target_type'],
            decimal_point=metadata.get('decimal_point'), volunit=metadata.get('volunit')))
    return dict(
        status='HIKYUU_FUND_TDX_PREFLIGHT_PROBED_NO_WRITES', production_writes=False,
        source_policy='HIKYUU_OFFICIAL_TDX_NATIVE_PERIODS_NO_LOCAL_AGGREGATION',
        target_start=START.isoformat(), completed_through=through.isoformat(),
        market_last_date=watermark, tdx_host=HOST, tdx_port=PORT,
        official_module_sha256=module_hash,
        official_directory_sha256=sha256_file(output / 'official-fund-directory.json'),
        scope_sha256=sha256_file(output / 'scope.json'),
        official_directory_errors=source_errors,
        tdx_directory_status=catalog_status,
        tdx_directory_name_suffixes=sum(
            row['status'] == 'NAME_SUFFIX_TRUNCATED' for row in directory_api.events),
        official_funds_by_market={market: len(sources[market]) for market in MARKET_NAMES},
        scope_states=dict(Counter(row['state'] for row in scope)),
        metadata_changed_during_probe=metadata_changed,
        missing_from_tdx_catalog=sum(row['tdx_metadata'] is None for row in matches),
        beijing=dict(candidates=bj_candidates,
                     status=('CANDIDATES_REQUIRE_VERIFICATION' if bj_candidates
                             else 'NO_CANDIDATES_IN_CURRENT_SOURCES_NOT_PROOF_OF_ABSENCE')),
        sample_identities=len(samples), samples=samples, sample_metadata=sample_metadata,
        by_period=by_period,
        source_errors=sum(row['status'] == 'SOURCE_ERROR' for row in details),
        limitations=('Sample depth and storage projections do not certify all fund history, '
                     'volume/amount units or BJ absence. This is not an import-ready plan.'))


def main():
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=CONTROL))
    report = dict(status='HIKYUU_FUND_TDX_PREFLIGHT_STOPPED_NO_WRITES',
                  production_writes=False, report_directory=str(output))
    try:
        report.update(run(output))
        code = 0 if not report['source_errors'] else 2
        if code:
            report['status'] = 'HIKYUU_FUND_TDX_PREFLIGHT_INCOMPLETE_NO_WRITES'
    except Exception as exc:
        report.update(error_type=type(exc).__name__, error=str(exc)[:400])
        code = 1
    durable_json(output / 'report.json', report)
    names = ('status', 'production_writes', 'target_start', 'completed_through',
             'official_funds_by_market', 'scope_states', 'missing_from_tdx_catalog',
             'official_directory_errors', 'tdx_directory_status',
             'tdx_directory_name_suffixes',
             'metadata_changed_during_probe',
             'beijing', 'by_period', 'source_errors', 'error_type', 'error',
             'sample_metadata',
             'report_directory')
    print(json.dumps({key: report[key] for key in names if key in report},
                     ensure_ascii=False, separators=(',', ':')), flush=True)
    return code


if __name__ == '__main__':
    raise SystemExit(main())
