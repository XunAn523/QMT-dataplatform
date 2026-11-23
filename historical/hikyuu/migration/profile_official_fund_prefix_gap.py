"""Inspect missing official fund code bands and existing Hikyuu fund types."""
import collections
import json
from pathlib import Path
import subprocess
import tempfile

from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from prepare_official_fund_gap import SOURCE_SHA256
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE


GAP_DIRECTORY = BASE / 'official_fund_gap/run_3r5v82zl'


def profile(db, gap_directory):
    receipt = json.loads((gap_directory / 'report.json').read_text())
    if (receipt.get('status') != 'FUND_GAP_CLASSIFIED_NO_WRITES'
            or receipt.get('source_sha256') != SOURCE_SHA256
            or receipt.get('held_funds') != 119):
        raise ValueError('Pinned fund-gap receipt changed')
    held = [json.loads(line) for line in (gap_directory / 'held.jsonl').read_text().splitlines()]
    if len(held) != 119 or any(row['reason'] != 'NO_PREFIX_RULE' for row in held):
        raise ValueError('Pinned fund-gap rows changed')
    rules = db.rows('SELECT market,codepre,type FROM hku_base.coderuletype ORDER BY market,length(codepre) DESC,codepre,type')
    target = db.rows('SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock WHERE type IN (4,5) ORDER BY market,code')
    grouped = collections.defaultdict(list)
    for row in held:
        grouped[(row['market'], row['code'][:3])].append(row)
    bands = []
    for (market, prefix), rows in sorted(grouped.items()):
        nearby = sorted((row for row in target if row['market'] == market),
                        key=lambda row: (abs(int(row['code']) - int(rows[0]['code'])), row['code']))[:8]
        bands.append(dict(market=market, prefix=prefix, missing_rows=len(rows),
                          first_code=min(row['code'] for row in rows),
                          last_code=max(row['code'] for row in rows),
                          source_examples=[dict(code=row['code'], name=row['name']) for row in rows[:3]],
                          closest_existing=nearby,
                          related_rules=[rule for rule in rules if rule['market'] == market
                                         and (rule['codepre'].startswith(prefix[:2])
                                              or prefix.startswith(rule['codepre']))]))
    return dict(status='FUND_PREFIX_GAP_PROFILE_NO_WRITES', production_writes=False,
                source_sha256=SOURCE_SHA256, missing_funds=len(held),
                prefix_bands=bands, rule_rows=len(rules), target_fund_rows=len(target),
                target_fund_type_counts=[dict(market=market, type=kind,
                                              rows=sum(row['market'] == market and int(row['type']) == kind for row in target))
                                         for market in ('SH', 'SZ') for kind in (4, 5)])


def main():
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    report = profile(MinuteDB(auth), GAP_DIRECTORY)
    root = BASE / 'official_fund_prefix_profile'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root))
    report['report_directory'] = str(output)
    durable_json(output / 'report.json', report)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
