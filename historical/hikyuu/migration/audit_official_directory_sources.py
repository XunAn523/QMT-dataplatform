"""Capture installed Hikyuu security sources and compare the live stock directory."""
import hashlib
import json
import math
from pathlib import Path
import re
import subprocess
import tempfile

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON


MARKETS = ('SH', 'SZ', 'BJ')
INDEX_SHA256 = '83496b8776ac3b2f858d1b378d54c31950a4cf788c7869e4dad50c2faa35e477'


def normalize_records(kind, market, raw):
    if not isinstance(raw, list) or (kind != 'fund' and not raw):
        raise ValueError(f'Empty or invalid official {kind} source for {market}')
    result = {}
    held = []
    for index, item in enumerate(raw):
        if not isinstance(item, dict):
            raise ValueError(f'Invalid official {kind} record for {market}')
        if kind == 'index':
            identity = item.get('market_code')
            if not isinstance(identity, str) or not re.fullmatch(r'(SH|SZ|BJ)[0-9]{6}', identity):
                raise ValueError('Invalid official index identity')
            source_market, code = identity[:2], identity[2:]
        else:
            raw_code = item.get('code', '')
            raw_name = item.get('name')
            if (kind == 'stock' and isinstance(raw_code, float) and math.isnan(raw_code)
                    and isinstance(raw_name, float) and math.isnan(raw_name)):
                held.append(dict(index=index, reason='SOURCE_CODE_AND_NAME_NAN'))
                continue
            source_market, code = market, str(raw_code)
            if not re.fullmatch(r'[0-9]{6}', code):
                raise ValueError(f'Invalid official {kind} identity for {market}: '
                                 f'code={raw_code!r}, type={type(raw_code).__name__}, '
                                 f'name={item.get("name")!r}')
        name = item.get('name')
        if not isinstance(name, str) or not name.strip():
            raise ValueError(f'Blank official {kind} name for {source_market}{code}')
        key = (source_market, code)
        if key in result and result[key] != name:
            raise ValueError(f'Conflicting official {kind} names for {source_market}{code}')
        result[key] = name
    if kind != 'fund' and not result:
        raise ValueError(f'No usable official {kind} records for {market}')
    return result, held


def compare(kind, source, target):
    missing = []
    conflicting = []
    matching = 0
    wrong_type = []
    inactive = []
    name_conflicts = []
    for (market, code), name in sorted(source.items()):
        row = target.get((market, code))
        if row is None:
            missing.append(dict(market=market, code=code, name=name))
            continue
        allowed = {'index': {2}, 'fund': {4, 5}, 'stock': {1, 3, 8, 9, 11}}[kind]
        if int(row['type']) not in allowed:
            wrong_type.append(dict(market=market, code=code, source_name=name,
                                   target_type=row['type']))
        if row['name'] != name:
            name_conflicts.append(dict(market=market, code=code, source_name=name,
                                       target_name=row['name']))
        if int(row['valid']) != 1:
            inactive.append(dict(market=market, code=code, source_name=name,
                                 target_name=row['name'], target_valid=row['valid']))
        if row['name'] != name or int(row['valid']) != 1:
            conflicting.append(dict(market=market, code=code, source_name=name,
                                    target_name=row['name'], target_valid=row['valid']))
        else:
            matching += 1
    return dict(source_rows=len(source), matching_names_and_valid=matching,
                missing_rows=len(missing), missing_examples=missing[:30],
                conflicting_rows=len(conflicting), conflict_examples=conflicting[:30],
                name_conflicting_rows=len(name_conflicts),
                name_conflict_examples=name_conflicts[:3],
                inactive_target_rows=len(inactive), inactive_examples=inactive[:3],
                wrong_type_rows=len(wrong_type), wrong_type_examples=wrong_type[:20])


def main():
    auth = json.loads(subprocess.check_output(
        ['sudo', '-n', 'python3', '-c', READER], text=True))
    db = MinuteDB(auth)
    root = BASE / 'official_directory_source_audit'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report = dict(status='COLLECTING_NO_DATABASE_WRITES', production_writes=False,
                  report_directory=str(output), sources={})
    durable_json(output / 'report.json', report)
    try:
        package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
        importer_hash = hashlib.sha256((package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest()
        if importer_hash != INDEX_SHA256:
            raise ValueError('Installed official directory importer changed')
        report['official_importer_sha256'] = importer_hash
        report['official_common_sha256'] = hashlib.sha256((package / 'common.py').read_bytes()).hexdigest()
        before = db.rows('SELECT market,code,name,type,valid,startDate,endDate '
                         'FROM hku_base.stock ORDER BY market,code')
        target = {(row['market'], row['code']): row for row in before}
        if len(target) != len(before):
            raise ValueError('Duplicate stock-directory keys')
        report['target_rows'] = len(before)

        from hikyuu.data.common import (get_fund_code_name_list,
                                        get_index_code_name_list,
                                        get_stk_code_name_list)

        source_records = {}
        for market in MARKETS:
            print('Collecting official stock list:', market, flush=True)
            stock, held = normalize_records('stock', market, get_stk_code_name_list(market))
            source_records[('stock', market)] = stock
            report['sources'][f'stock_{market}'] = compare('stock', stock, target)
            report['sources'][f'stock_{market}']['held_source_rows'] = len(held)
            report['sources'][f'stock_{market}']['held_examples'] = held[:20]
            durable_json(output / 'report.json', report)

        for market in MARKETS:
            print('Collecting official fund list:', market, flush=True)
            fund, held = normalize_records('fund', market, get_fund_code_name_list(market))
            if held:
                raise ValueError(f'Unexpected held official fund rows for {market}')
            if market in ('SH', 'SZ') and not fund:
                raise ValueError(f'Empty official fund source for {market}')
            source_records[('fund', market)] = fund
            report['sources'][f'fund_{market}'] = compare('fund', fund, target)
            durable_json(output / 'report.json', report)

        print('Collecting official index list', flush=True)
        indices, held = normalize_records('index', '', get_index_code_name_list())
        if held:
            raise ValueError('Unexpected held official index rows')
        source_records[('index', 'all')] = indices
        report['sources']['index'] = compare('index', indices, target)
        report['benchmark_indices'] = [
            dict(market=market, code=code, target=target.get((market, code)),
                 official_name=indices.get((market, code)))
            for market, code in (('SH', '000001'), ('SH', '000300'),
                                 ('SZ', '399001'), ('BJ', '899050'))]
        if db.rows('SELECT market,code,name,type,valid,startDate,endDate '
                   'FROM hku_base.stock ORDER BY market,code') != before:
            raise ValueError('Stock directory changed during official crawl')
        records = [dict(source=kind, market=market, code=code, name=name)
                   for (kind, _), source in source_records.items()
                   for (market, code), name in source.items()]
        records.sort(key=lambda row: (row['source'], row['market'], row['code']))
        payload = ''.join(json.dumps(row, ensure_ascii=False, sort_keys=True) + '\n'
                          for row in records).encode()
        (output / 'official-source-snapshot.jsonl').write_bytes(payload)
        report.update(status='OFFICIAL_DIRECTORY_SOURCES_COMPARED_NO_WRITES',
                      source_rows=len(records), source_sha256=hashlib.sha256(payload).hexdigest())
    except Exception as exc:
        report.update(status='SOURCE_AUDIT_STOPPED_NO_WRITES', error=str(exc))
        raise
    finally:
        durable_json(output / 'report.json', report)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
