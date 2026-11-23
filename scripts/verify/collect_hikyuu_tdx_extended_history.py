"""Capture native DAY/WEEK/MONTH/QUARTER/YEAR history; never write a database.

The accepted inventory fixes identities and cutoff. Raw replies and storage
encoding are pinned separately. These are sources, not permission to overwrite
existing rows: exact target reconciliation and a publication plan follow later.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
import argparse
import datetime as dt
import gzip
import json
from pathlib import Path
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))

from hikyuu_daily_incremental import (
    bar_stamp, durable_json, encode_index_bar, encode_rowbinary, enabled_periods,
    load_registry, selected_closed_period, sha256_file, stamp_day)
from prepare_hikyuu_direct_tdx_backfill import (
    close_apis, current_api, official_module_hash)
from probe_index_kline_feasibility import HOST, MARKETS, PORT
from test_qmt_isolated import BASE
from hikyuu_kline_coverage_preflight import OUTPUT_ROOT as INVENTORY_ROOT

CONTROL = BASE / 'tdx_extended_history_20261022'
NAMES = ('DAY', 'WEEK', 'MONTH', 'QUARTER', 'YEAR')
WORKERS = 4
MAX_PAGES = 32
SUCCESS = 'HIKYUU_TDX_EXTENDED_HISTORY_CAPTURED_NOT_PUBLISHED'


def write_line(stream, value):
    stream.write(json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(',', ':'))+'\n')


def read_inventory(directory):
    directory = Path(directory).resolve()
    if directory.parent != INVENTORY_ROOT.resolve() or not directory.name.startswith('run_'):
        raise ValueError('Inventory directory is outside the coverage evidence root')
    proof = json.loads((directory/'evidence-sha256.json').read_text(encoding='utf-8'))
    required = {'scope.json', 'snapshot-before.json', 'snapshot-after.json',
                'ranges-and-review.jsonl.gz', 'day-counts.jsonl.gz',
                'tdx-depth-samples.jsonl', 'tdx-depth-samples-summary.json'}
    if set(proof) != required:
        raise ValueError('Coverage evidence manifest differs')
    for name, digest in proof.items():
        if not re.fullmatch('[0-9a-f]{64}', digest) or sha256_file(directory/name) != digest:
            raise ValueError('Coverage evidence file changed: '+name)
    report = json.loads((directory/'report.json').read_text(encoding='utf-8'))
    before = json.loads((directory/'snapshot-before.json').read_text(encoding='utf-8'))
    after = json.loads((directory/'snapshot-after.json').read_text(encoding='utf-8'))
    scope = json.loads((directory/'scope.json').read_text(encoding='utf-8'))
    if (report.get('status') != 'HIKYUU_KLINE_COVERAGE_INVENTORIED_NOT_A_COMPLETENESS_CERTIFICATE'
            or report.get('production_writes') is not False or before != after
            or before['through'] != report.get('captured_through')):
        raise ValueError('Inventory acceptance or cutoff differs')
    dt.date.fromisoformat(before['through'])
    keys = [(row['market'], row['code']) for row in scope]
    if not keys or keys != sorted(set(keys)):
        raise ValueError('Inventory identities are unordered or duplicated')
    for row in scope:
        if (row['market'] not in MARKETS or not re.fullmatch(r'\d{6}', row['code'])
                or row['type'] not in {'EQUITY': (1, 8, 9, 11), 'INDEX': (2,), 'FUND': (4, 5)}.get(row['kind'], ())):
            raise ValueError('Unsupported inventory identity')
    if dict(Counter(row['kind'] for row in scope)) != report.get('scope_by_kind'):
        raise ValueError('Inventory identity counts differ')
    return scope, before['through']


def inventory_diagnosis(directory, scope):
    empty = Counter()
    active_empty = Counter()
    with gzip.open(Path(directory)/'ranges-and-review.jsonl.gz', 'rt', encoding='utf-8') as stream:
        identities = {(row['market'], row['code']): row for row in scope}
        for line in stream:
            row = json.loads(line)
            identity = identities.get((row['market'], row['code']))
            if identity is None:
                raise ValueError('Coverage contains an unrelated identity')
            if row['status'] == 'NO_DATA':
                empty[(row['period'], row['kind'])] += 1
                if identity['valid']:
                    active_empty[(row['period'], row['kind'])] += 1
    return {name: {kind: dict(empty=empty[(name,kind)], active_empty=active_empty[(name,kind)])
                   for kind in ('EQUITY', 'INDEX', 'FUND')} for name in NAMES}


def getter(api, identity, period, offset, count):
    method = api.get_index_bars if identity['kind']=='INDEX' else api.get_security_bars
    bars = method(period['tdx_category'], MARKETS[identity['market']], identity['code'], offset, count)
    if not isinstance(bars, list) or len(bars) > count:
        raise ConnectionError('TDX returned an invalid page')
    return bars


def capture_once(identity, period, through, directory):
    api = current_api()
    name, market, code = period['name'], identity['market'], identity['code']
    stem = market.lower()+code
    raw_path, encoded_path = directory/(stem+'.raw.jsonl.gz'), directory/(stem+'.rowbinary')
    rows, rejected, issues = 0, Counter(), Counter()
    first = last = previous_oldest = None
    requests = 0
    with gzip.open(raw_path, 'wt', encoding='utf-8') as raw, encoded_path.open('wb') as encoded, \
            gzip.open(directory/(stem+'.issues.jsonl.gz'), 'wt', encoding='utf-8') as errors:
        selected = {}
        for page in range(MAX_PAGES):
            offset = page*800
            bars = getter(api, identity, period, offset, 800)
            requests += 1
            write_line(raw, dict(offset=offset, count=800, bars=bars))
            if not bars:
                confirmation = getter(api, identity, period, offset, 800)
                requests += 1
                write_line(raw, dict(offset=offset, count=800, empty_confirmation=confirmation))
                if confirmation != []:
                    raise ConnectionError('TDX empty page was not reproduced')
                break
            stamps = [bar_stamp(name, bar) for bar in bars]
            if stamps != sorted(set(stamps)) or (previous_oldest is not None and stamps[-1] >= previous_oldest):
                raise ValueError('TDX pagination is unordered, overlapping or duplicate')
            previous_oldest = stamps[0]
            for stamp, bar in zip(stamps, bars):
                text = stamp_day(stamp)
                day = dt.date.fromisoformat(text)
                if day > through or (name != 'DAY' and not selected_closed_period(name, day, through)):
                    continue
                try:
                    row, issue, _ = encode_index_bar(name, market, code, bar, {text})
                    binary = encode_rowbinary(row, name)
                except (ValueError, TypeError, OverflowError) as exc:
                    rejected[type(exc).__name__] += 1
                    write_line(errors, dict(stamp=stamp, status='UNENCODABLE_SOURCE', error=str(exc), raw=bar))
                    continue
                if issue:
                    issues['NATIVE_OHLC_RELATION'] += 1
                    write_line(errors, dict(stamp=stamp, status='NATIVE_OHLC_RELATION', issue=issue, raw=bar))
                selected[stamp] = binary
            if len(bars) < 800:
                boundary_offset = offset+len(bars)
                for _ in range(2):
                    tail = getter(api, identity, period, boundary_offset, 1)
                    requests += 1
                    write_line(raw, dict(offset=boundary_offset, count=1, boundary_confirmation=tail))
                    if tail:
                        raise ConnectionError('TDX short page is not a true boundary')
                break
        else:
            raise ValueError('TDX full-history scan reached 32 pages without a proven boundary')
        for stamp in sorted(selected):
            encoded.write(selected[stamp])
            rows += 1
            first = first or stamp
            last = stamp
    files = {path.name: dict(bytes=path.stat().st_size, sha256=sha256_file(path))
             for path in (raw_path, encoded_path, directory/(stem+'.issues.jsonl.gz'))}
    return dict(kind=identity['kind'], market=market, code=code, period=name,
                status='SOURCE_BARS' if rows else 'SOURCE_EMPTY' if requests==2 else 'NO_SELECTED_CLOSED_BARS',
                rows=rows, first=first, last=last, requests=requests,
                rejected=dict(rejected), retained_issues=dict(issues), files=files)


def capture(identity, period, through, directory):
    for attempt in range(3):
        try:
            return capture_once(identity, period, through, directory)
        except (ConnectionError, OSError) as exc:
            current_api(reset=True)
            if attempt < 2:
                time.sleep(0.5*(attempt+1))
                continue
            error = exc
        except Exception as exc:
            error = exc
        break
    return dict(kind=identity['kind'], market=identity['market'], code=identity['code'],
                period=period['name'], status='SOURCE_ERROR', error_type=type(error).__name__, error=str(error)[:500])


def summarize(receipts):
    result = {}
    for kind in ('EQUITY', 'INDEX', 'FUND'):
        selected = [row for row in receipts if row['kind']==kind]
        first = [stamp_day(row['first']) for row in selected if row.get('first')]
        last = [stamp_day(row['last']) for row in selected if row.get('last')]
        result[kind] = dict(first_range=[min(first), max(first)] if first else None,
                            last_range=[min(last), max(last)] if last else None,
                            source_empty=sum(row['status']=='SOURCE_EMPTY' for row in selected),
                            source_errors=sum(row['status']=='SOURCE_ERROR' for row in selected),
                            rejected=sum(sum(row.get('rejected', {}).values()) for row in selected),
                            retained_issues=sum(sum(row.get('retained_issues', {}).values()) for row in selected))
    return result


def run(inventory, output):
    scope, cutoff = read_inventory(inventory)
    through = dt.date.fromisoformat(cutoff)
    module_hash = official_module_hash()
    diagnosis = inventory_diagnosis(inventory, scope)
    durable_json(output/'inventory-diagnosis.json', diagnosis)
    durable_json(output/'scope.json', scope)
    durable_json(output/'source-policy.json', dict(
        inventory_directory=str(Path(inventory).resolve()), captured_through=cutoff,
        inventory_manifest_sha256=sha256_file(Path(inventory)/'evidence-sha256.json'),
        official_module_sha256=module_hash, host=HOST, port=PORT,
        source_policy='NATIVE_TDX_FULL_AVAILABLE_HISTORY_NO_LOCAL_AGGREGATION',
        database_writes=False, source_only=True, workers=WORKERS,
        capture_script_sha256=sha256_file(Path(__file__)),
        encoding_contract_sha256=sha256_file(ROOT/'historical/hikyuu/migration/hikyuu_daily_incremental.py'),
        registry_sha256=sha256_file(ROOT/'historical/hikyuu/migration/hikyuu_daily_periods.json')))
    summaries, errors = {}, 0
    for period in enabled_periods(load_registry()):
        if period['name'] not in NAMES:
            continue
        directory = output/period['name'].lower()
        directory.mkdir()
        print(json.dumps(dict(period=period['name'], phase='CAPTURING_NATIVE_HISTORY'), separators=(',', ':')), flush=True)
        receipts = []
        try:
            with (directory/'receipts.jsonl').open('w', encoding='utf-8') as receipt_file, \
                    ThreadPoolExecutor(max_workers=WORKERS) as pool:
                futures = [pool.submit(capture, row, period, through, directory) for row in scope]
                for future in as_completed(futures):
                    row = future.result()
                    receipts.append(row)
                    write_line(receipt_file, row)
                    receipt_file.flush()
        finally:
            close_apis()
        summaries[period['name']] = summarize(receipts)
        errors += sum(row['status']=='SOURCE_ERROR' for row in receipts)
        print(json.dumps(dict(period=period['name'], captured=summaries[period['name']]), separators=(',', ':')), flush=True)
    durable_json(output/'receipts-sha256.json', {
        name.lower()+'/receipts.jsonl': sha256_file(output/name.lower()/'receipts.jsonl') for name in NAMES})
    return dict(status=SUCCESS if errors==0 else 'HIKYUU_TDX_EXTENDED_HISTORY_INCOMPLETE_NOT_PUBLISHED',
                production_writes=False, captured_through=cutoff, source_errors=errors,
                periods=summaries, source_only=True, existing_values_not_compared=True,
                active_empty_day_identities={kind:diagnosis['DAY'][kind]['active_empty'] for kind in diagnosis['DAY']},
                report_directory=str(output))


def main():
    import tempfile
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inventory-directory', required=True)
    args = parser.parse_args()
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=CONTROL))
    report = dict(status='STARTED_NO_DATABASE_WRITES', production_writes=False, report_directory=str(output))
    durable_json(output/'report.json', report)
    try:
        report = run(args.inventory_directory, output)
        print(json.dumps({key:value for key,value in report.items() if key!='periods'}, separators=(',', ':')), flush=True)
        return 0 if report['status']==SUCCESS else 1
    except Exception as exc:
        report.update(status='HIKYUU_TDX_EXTENDED_HISTORY_STOPPED_NO_WRITES',
                      error_type=type(exc).__name__, error=str(exc)[:700])
        print(json.dumps(report, ensure_ascii=False), flush=True)
        return 1
    finally:
        durable_json(output/'report.json', report)


if __name__ == '__main__':
    raise SystemExit(main())
