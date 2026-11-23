"""Read-only source/target reconciliation and missing-key candidate files.

Never replace or delete existing values. Sources that end before live history
leave that live tail intact. Candidate files require a later reviewed publisher.
"""
from collections import Counter
import argparse
import datetime as dt
import gzip
import hashlib
import json
from pathlib import Path
import re
import struct
import sys
import tempfile
from urllib.error import HTTPError
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT/'historical/hikyuu/migration'))

from collect_hikyuu_tdx_extended_history import CONTROL as SOURCE_ROOT, NAMES, SUCCESS as SOURCE_SUCCESS
from collect_hikyuu_tdx_extended_history import read_inventory, write_line
from hikyuu_clickhouse_auth import load_auth
from hikyuu_daily_incremental import (
    FIELDS, MODULE_SHA256, durable_json, enabled_periods, encode_rowbinary, load_registry,
    schema_snapshot, sha256_file)
from import_first_minute_day import MinuteDB
from probe_index_kline_feasibility import MARKETS
from test_qmt_isolated import BASE

CONTROL = BASE/'tdx_extended_additions_20261022'
BATCH_SIZE = 32
SUCCESS = 'HIKYUU_TDX_EXTENDED_ADDITIONS_PREPARED_REQUIRES_REVIEW_NO_WRITES'


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def validate_sources(directory):
    directory = Path(directory).resolve()
    if directory.parent != SOURCE_ROOT.resolve() or not directory.name.startswith('run_'):
        raise ValueError('Source directory is outside the evidence root')
    report, policy = read(directory/'report.json'), read(directory/'source-policy.json')
    if (report.get('status') != SOURCE_SUCCESS or report.get('production_writes') is not False
            or report.get('source_errors') != 0 or not report.get('source_only')
            or policy.get('source_policy') != 'NATIVE_TDX_FULL_AVAILABLE_HISTORY_NO_LOCAL_AGGREGATION'
            or policy.get('database_writes') is not False
            or policy.get('official_module_sha256') != MODULE_SHA256):
        raise ValueError('Source collection is not accepted read-only evidence')
    scope, cutoff = read_inventory(policy['inventory_directory'])
    if (read(directory/'scope.json') != scope or report.get('captured_through') != cutoff
            or policy.get('captured_through') != cutoff
            or policy.get('inventory_manifest_sha256') != sha256_file(Path(policy['inventory_directory'])/'evidence-sha256.json')):
        raise ValueError('Source scope, inventory hash or cutoff changed')
    for field, path in (
            ('capture_script_sha256', ROOT/'scripts/verify/collect_hikyuu_tdx_extended_history.py'),
            ('encoding_contract_sha256', ROOT/'historical/hikyuu/migration/hikyuu_daily_incremental.py'),
            ('registry_sha256', ROOT/'historical/hikyuu/migration/hikyuu_daily_periods.json')):
        if policy.get(field) != sha256_file(path):
            raise ValueError('Source encoding contract changed: '+field)
    manifest = read(directory/'receipts-sha256.json')
    if set(manifest) != {name.lower()+'/receipts.jsonl' for name in NAMES}:
        raise ValueError('Source receipt manifest has unexpected periods')
    keys = {(row['market'], row['code']):row for row in scope}
    receipts = {}
    for name in NAMES:
        path = directory/name.lower()/'receipts.jsonl'
        if manifest[name.lower()+'/receipts.jsonl'] != sha256_file(path):
            raise ValueError('Source period receipts changed: '+name)
        found = {}
        for line in path.read_text(encoding='utf-8').splitlines():
            row = json.loads(line)
            key = row['market'], row['code']
            if (key not in keys or key in found or row.get('period') != name
                    or row.get('kind') != keys[key]['kind']
                    or row.get('status') not in {'SOURCE_BARS', 'SOURCE_EMPTY', 'NO_SELECTED_CLOSED_BARS'}
                    or sum(row.get('rejected', {}).values())):
                raise ValueError('Unexpected, duplicate or rejected source receipt')
            stem = row['market'].lower()+row['code']
            expected = {stem+'.raw.jsonl.gz', stem+'.rowbinary', stem+'.issues.jsonl.gz'}
            if set(row.get('files', {})) != expected:
                raise ValueError('Source receipt file set differs')
            for file, proof in row['files'].items():
                target = path.parent/file
                if target.stat().st_size != proof['bytes'] or sha256_file(target) != proof['sha256']:
                    raise ValueError('Source file changed: '+name+'/'+file)
            found[key] = row
        if set(found) != set(keys):
            raise ValueError('Source receipt identity scope is incomplete')
        receipts[name] = found
    return scope, cutoff, receipts


def decode_source(path, name, identity, receipt):
    raw = Path(path).read_bytes()
    layout = struct.Struct('<2s6sIIIIIQQ' if name=='DAY' else '<B2sB6sIIIIIQQ')
    if len(raw)%layout.size or len(raw)//layout.size != receipt['rows']:
        raise ValueError('Source RowBinary width or row count differs')
    result = {}
    epochs = []
    for value in layout.iter_unpack(raw):
        if name=='DAY':
            market, code, payload = value[0], value[1], value[2:]
        else:
            if value[0] != 2 or value[2] != 6:
                raise ValueError('Source RowBinary string width changed')
            market, code, payload = value[1], value[3], value[4:]
        if (market.decode('ascii') != identity['market'] or code.decode('ascii') != identity['code']
                or payload[0] in result):
            raise ValueError('Source RowBinary contains duplicate or unrelated keys')
        result[payload[0]] = payload
        epochs.append(payload[0])
    if epochs != sorted(epochs):
        raise ValueError('Source RowBinary dates are unordered')
    for label, epoch in (('first', epochs[0] if epochs else None), ('last', epochs[-1] if epochs else None)):
        stamp = int(dt.datetime.fromtimestamp(epoch, ZoneInfo('Asia/Shanghai')).strftime('%Y%m%d%H%M')) if epoch is not None else None
        if receipt.get(label) != stamp:
            raise ValueError('Source date boundary differs from receipt')
    return result


def live_query(period, market, codes, cutoff):
    if (period['name'] not in NAMES or period['target_table'] !=
            {row['name']:row['target_table'] for row in enabled_periods(load_registry()) if row['name'] in NAMES}.get(period['name'])
            or market not in MARKETS or not codes
            or any(not re.fullmatch(r'\d{6}', code) for code in codes)):
        raise ValueError('Unsafe target comparison query')
    end = (dt.date.fromisoformat(cutoff)+dt.timedelta(days=1)).isoformat()
    return ("SELECT toString(code) AS code,groupArray(tuple(toUInt32(date),open,high,low,close,amount,volume)) AS payloads "
            'FROM hku_data.'+period['target_table']+" PREWHERE market='"+market+"' AND code IN ("
            + ','.join("'"+code+"'" for code in codes)+')'
            + " WHERE date<toDateTime('"+end+" 00:00:00','Asia/Shanghai') GROUP BY code")


def read_live(db, period, market, codes, cutoff):
    try:
        return db.rows(live_query(period, market, codes, cutoff), max_rows_to_read=50000000)
    except HTTPError as exc:
        detail = exc.read(4096).decode('utf-8', errors='replace')
        if exc.code==500 and 'Code: 158.' in detail and 'TOO_MANY_ROWS' in detail and len(codes)>1:
            middle = len(codes)//2
            return read_live(db, period, market, codes[:middle], cutoff)+read_live(db, period, market, codes[middle:], cutoff)
        raise ValueError('Target comparison SELECT failed: HTTP '+str(exc.code)+': '+detail[:700]) from exc


def date_text(epoch):
    return dt.datetime.fromtimestamp(epoch, ZoneInfo('Asia/Shanghai')).date().isoformat() if epoch is not None else None


def compare_identity(source, live, identity, name, conflicts, candidate):
    live_by_date = {}
    fingerprint = hashlib.sha256()
    for item in sorted(tuple(int(value) for value in payload) for payload in live):
        if len(item) != 7:
            raise ValueError('Unexpected live payload width')
        live_by_date.setdefault(item[0], []).append(item)
        fingerprint.update(encode_rowbinary(dict(zip(FIELDS, (identity['market'], identity['code'], *item))), name))
    counts = Counter()
    missing = []
    for epoch, payload in sorted(source.items()):
        current = live_by_date.get(epoch, [])
        if not current:
            counts['missing'] += 1
            missing.append(epoch)
            candidate.write(encode_rowbinary(dict(zip(FIELDS, (identity['market'], identity['code'], *payload))), name))
        elif len(current)==1 and current[0]==payload:
            counts['exact'] += 1
        else:
            counts['conflicting'] += 1
            write_line(conflicts, dict(period=name, kind=identity['kind'], market=identity['market'],
                code=identity['code'], date=date_text(epoch), source=payload, live=current,
                action='KEEP_EXISTING_NO_OVERWRITE'))
    counts['live_only'] = sum(len(values) for epoch,values in live_by_date.items() if epoch not in source)
    counts['duplicate_live_rows'] = sum(len(values)-1 for values in live_by_date.values())
    oldest, newest = (min(source), max(source)) if source else (None, None)
    live_first, live_last = (min(live_by_date), max(live_by_date)) if live_by_date else (None, None)
    return dict(period=name, kind=identity['kind'], market=identity['market'], code=identity['code'],
                **{field:counts[field] for field in ('missing', 'exact', 'conflicting', 'live_only', 'duplicate_live_rows')},
                missing_first=date_text(min(missing)) if missing else None,
                missing_last=date_text(max(missing)) if missing else None,
                source_first=date_text(oldest), source_last=date_text(newest),
                live_first=date_text(live_first), live_last=date_text(live_last),
                source_behind_live=bool(newest is not None and live_last is not None and newest<live_last),
                source_empty_with_live=not source and bool(live_by_date),
                live_before_sha256=fingerprint.hexdigest(), live_rows=len(live))


def period_summary(records):
    result = {}
    for kind in ('EQUITY', 'INDEX', 'FUND'):
        rows = [row for row in records if row['kind']==kind]
        first = [row['missing_first'] for row in rows if row['missing_first']]
        last = [row['missing_last'] for row in rows if row['missing_last']]
        result[kind] = dict(add_range=[min(first), max(last)] if first else None,
            missing=sum(row['missing'] for row in rows),
            conflicting=sum(row['conflicting'] for row in rows),
            duplicate_live_rows=sum(row['duplicate_live_rows'] for row in rows),
            source_behind_live_identities=sum(row['source_behind_live'] for row in rows),
            source_empty_with_live=sum(row['source_empty_with_live'] for row in rows))
    return result


def run(db, source_directory, output):
    source_directory = Path(source_directory).resolve()
    scope, cutoff, receipts = validate_sources(source_directory)
    periods = [row for row in enabled_periods(load_registry()) if row['name'] in NAMES]
    before = schema_snapshot(db, periods)
    for period in periods:
        actual_columns = [(row['name'], row['type']) for row in before['columns'] if row['table']==period['target_table']]
        expected_columns = [('market', 'FixedString(2)' if period['name']=='DAY' else 'String'),
                            ('code', 'FixedString(6)' if period['name']=='DAY' else 'String'),
                            ('date', 'DateTime')] + [(field, 'UInt32') for field in ('open', 'high', 'low', 'close')]
        expected_columns += [('amount', 'UInt64'), ('volume', 'UInt64')]
        if actual_columns != expected_columns:
            raise ValueError('Formal table encoding differs: '+period['target_table'])
    current = db.rows('SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock ORDER BY market,code')
    metadata = {(row['market'], row['code']):row for row in current}
    if len(metadata)!=len(current) or any(metadata.get((row['market'], row['code']), {}).get('type') != row['type'] for row in scope):
        raise ValueError('Source identity metadata changed or is duplicated')
    durable_json(output/'schema-before.json', before)
    candidates = output/'candidates'
    candidates.mkdir()
    summaries, batches, totals, lagging_day_examples, start_reviews = {}, [], Counter(), [], {}
    with gzip.open(output/'comparisons.jsonl.gz', 'wt', encoding='utf-8') as comparisons, \
            gzip.open(output/'conflicts.jsonl.gz', 'wt', encoding='utf-8') as conflicts:
        for period in periods:
            name = period['name']
            records = []
            for market in sorted(MARKETS):
                identities = [row for row in scope if row['market']==market]
                for offset in range(0, len(identities), BATCH_SIZE):
                    group = identities[offset:offset+BATCH_SIZE]
                    live = read_live(db, period, market, [row['code'] for row in group], cutoff)
                    actual = {row['code']:row['payloads'] for row in live}
                    if len(actual)!=len(live) or set(actual)-{row['code'] for row in group}:
                        raise ValueError('Target comparison returned duplicate or unrelated identities')
                    path = candidates/(name.lower()+'-'+market.lower()+'-'+str(offset//BATCH_SIZE).zfill(4)+'.rowbinary')
                    batch_records = []
                    with path.open('wb') as candidate:
                        for identity in group:
                            receipt = receipts[name][(market, identity['code'])]
                            source = decode_source(source_directory/name.lower()/(market.lower()+identity['code']+'.rowbinary'), name, identity, receipt)
                            record = compare_identity(source, actual.get(identity['code'], []), identity, name, conflicts, candidate)
                            key = market, identity['code']
                            if record['missing_first']:
                                first = int(record['missing_first'].replace('-', ''))
                                if first < int(metadata[key]['startDate']):
                                    previous = start_reviews.get(key)
                                    if previous is None or first < previous['earliest_added_data_date']:
                                        start_reviews[key] = dict(kind=identity['kind'], market=market, code=identity['code'],
                                            current=metadata[key], earliest_added_data_date=first,
                                            action='REVIEW_CLIENT_VISIBILITY_NOT_AN_IPO_DATE_ASSERTION')
                            write_line(comparisons, record)
                            records.append(record)
                            batch_records.append(record)
                    batches.append(dict(period=name, target_table=period['target_table'], market=market,
                        file=str(path.relative_to(output)), bytes=path.stat().st_size, sha256=sha256_file(path),
                        missing=sum(row['missing'] for row in batch_records),
                        identities=[{key:row[key] for key in ('market', 'code', 'live_rows', 'live_before_sha256')} for row in batch_records]))
            summaries[name] = period_summary(records)
            if name=='DAY':
                lagging_day_examples = sorted([
                    {key:row[key] for key in ('kind', 'market', 'code', 'source_first', 'source_last', 'live_first', 'live_last')}
                    for row in records if row['source_behind_live']], key=lambda row:row['source_last'])[:3]
            for row in records:
                for field in ('missing', 'conflicting', 'duplicate_live_rows'):
                    totals[field] += row[field]
            print(json.dumps(dict(period=name, comparison=summaries[name]), separators=(',', ':')), flush=True)
    after = schema_snapshot(db, periods)
    if before != after:
        raise ValueError('Formal table schema or UUID changed during comparison')
    durable_json(output/'plan.json', dict(schema_version=1, source_directory=str(source_directory),
        source_policy_sha256=sha256_file(source_directory/'source-policy.json'), captured_through=cutoff,
        action='ADD_MISSING_KEYS_KEEP_ALL_EXISTING_VALUES', requires_review=True,
        automatic_publication_allowed=False, schema=before, scope=scope, periods=summaries, batches=batches,
        metadata_before=[metadata[(row['market'], row['code'])] for row in scope],
        metadata_start_date_review=[start_reviews[key] for key in sorted(start_reviews)]))
    return dict(status=SUCCESS, production_writes=False, captured_through=cutoff, periods=summaries,
        missing_rows=totals['missing'], conflicting_existing_rows=totals['conflicting'],
        duplicate_live_rows=totals['duplicate_live_rows'], requires_review=True,
        database_writes_this_run=False, schema_uuids_unchanged=True,
        target_recheck_required_before_publish=True, source_behind_live_day_examples=lagging_day_examples,
        metadata_start_date_review_identities=len(start_reviews),
        plan_sha256=sha256_file(output/'plan.json'),
        report_directory=str(output))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory', required=True)
    args = parser.parse_args()
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=CONTROL))
    report = dict(status='STARTED_NO_WRITES', production_writes=False, report_directory=str(output))
    durable_json(output/'report.json', report)
    try:
        report = run(MinuteDB(load_auth()), args.source_directory, output)
        print(json.dumps({key:value for key,value in report.items() if key!='periods'}, separators=(',', ':')), flush=True)
        return 0
    except Exception as exc:
        report.update(status='HIKYUU_TDX_EXTENDED_ADDITIONS_STOPPED_NO_WRITES',
                      error_type=type(exc).__name__, error=str(exc)[:1000])
        print(json.dumps(report, ensure_ascii=False), flush=True)
        return 1
    finally:
        durable_json(output/'report.json', report)


if __name__=='__main__':
    raise SystemExit(main())
