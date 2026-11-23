"""Classify missing official funds against Hikyuu's live code-prefix rules."""
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


SOURCE_DIRECTORY = BASE / 'official_directory_source_audit/run_wm1o_82w'
SOURCE_SHA256 = '6e4f76b215627ee91543b3e76357a47022e8e90260564f0a3d9ae0c70be3bd8d'


def classify(code, market, rules):
    matches = [(len(row['codepre']), int(row['type'])) for row in rules
               if row['market'] == market and code.startswith(row['codepre'])]
    if not matches:
        return None, 'NO_PREFIX_RULE'
    longest = max(length for length, _ in matches)
    types = {kind for length, kind in matches if length == longest}
    if len(types) != 1:
        return None, 'AMBIGUOUS_PREFIX_RULE'
    kind = types.pop()
    if kind not in (4, 5):
        return None, f'NON_FUND_PREFIX_TYPE_{kind}'
    return kind, None


def prepare(db, source_directory):
    source_path = source_directory / 'official-source-snapshot.jsonl'
    payload = source_path.read_bytes()
    if hashlib.sha256(payload).hexdigest() != SOURCE_SHA256:
        raise ValueError('Official source snapshot changed')
    source_report = json.loads((source_directory / 'report.json').read_text())
    if source_report.get('status') != 'OFFICIAL_DIRECTORY_SOURCES_COMPARED_NO_WRITES' or source_report.get('source_sha256') != SOURCE_SHA256:
        raise ValueError('Official source audit receipt changed')
    sources = [json.loads(line) for line in payload.splitlines()]
    funds = [row for row in sources if row['source'] == 'fund' and row['market'] in ('SH', 'SZ')]
    if len(funds) != 2151 or len({(row['market'], row['code']) for row in funds}) != len(funds):
        raise ValueError('Official fund identities changed')
    before = db.rows('SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock ORDER BY market,code')
    if len(before) != len({(row['market'], row['code']) for row in before}):
        raise ValueError('Duplicate target directory keys')
    target = {(row['market'], row['code']): row for row in before}
    rules = db.rows('SELECT market,codepre,type FROM hku_base.coderuletype ORDER BY market,length(codepre) DESC,codepre,type')
    if not rules:
        raise ValueError('Hikyuu code-prefix rules missing')
    missing = [row for row in funds if (row['market'], row['code']) not in target]
    candidates, held = [], []
    for row in missing:
        kind, reason = classify(row['code'], row['market'], rules)
        if reason:
            held.append({**row, 'reason': reason})
        else:
            candidates.append(dict(market=row['market'], code=row['code'], name=row['name'], type=kind))
    if db.rows('SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock ORDER BY market,code') != before:
        raise ValueError('Stock directory changed during classification')
    return dict(status='FUND_GAP_CLASSIFIED_NO_WRITES', production_writes=False,
                source_sha256=SOURCE_SHA256, source_funds=len(funds),
                target_rows=len(before), missing_funds=len(missing),
                classified_funds=len(candidates), held_funds=len(held),
                by_market_type=[dict(market=market, type=kind,
                                     rows=sum(x['market'] == market and x['type'] == kind for x in candidates))
                                for market in ('SH', 'SZ') for kind in (4, 5)],
                held=held, candidates=candidates)


def main():
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    result = prepare(MinuteDB(auth), SOURCE_DIRECTORY)
    root = BASE / 'official_fund_gap'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    candidates = result.pop('candidates')
    held = result.pop('held')
    (output / 'candidates.jsonl').write_text(''.join(json.dumps(x, ensure_ascii=False, sort_keys=True) + '\n' for x in candidates))
    (output / 'held.jsonl').write_text(''.join(json.dumps(x, ensure_ascii=False, sort_keys=True) + '\n' for x in held))
    result['report_directory'] = str(output)
    durable_json(output / 'report.json', result)
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
