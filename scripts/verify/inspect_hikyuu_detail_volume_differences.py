"""Read-only diagnostics for volume-only holds in a pinned detail screening."""
import argparse
from collections import Counter, defaultdict
from decimal import Decimal
import json
from pathlib import Path

from audit_hikyuu_detail_day_quality import analyze
from replay_hikyuu_detail_time_rules import ordered_pages
from review_hikyuu_detail_mapping import read, sha, verify_receipt
from screen_hikyuu_detail_capture import capture_scope


FLAG = 'RAW_VOLUME_SUM_DIFFERS_UNITS_UNCONFIRMED'
THRESHOLDS = (('le_0.01pct', Decimal('0.0001')), ('le_0.1pct', Decimal('0.001')),
              ('le_1pct', Decimal('0.01')), ('le_5pct', Decimal('0.05')))


def volume_band(total, reference):
    if reference <= 0:
        return 'nonpositive_day_volume'
    difference = abs(total - reference) / reference
    for name, limit in THRESHOLDS:
        if difference <= limit:
            return name
    return 'above_5pct'


def run(source, screening, day, plan_sha):
    scope = capture_scope(source, day, plan_sha)
    report = read(screening / 'report.json')
    raw = (screening / 'screening.jsonl').read_bytes()
    if (report.get('status') != 'TDX_DETAIL_DAILY_SOURCE_SCREENED_NO_WRITES'
            or report.get('day') != day or report.get('source_plan_sha256') != plan_sha
            or report.get('screening_sha256') != sha(raw)):
        raise ValueError('Screening receipt or hash differs')
    items = [json.loads(line) for line in raw.splitlines()]
    keys = {(r['identity'], r['dataset']) for r in items}
    if len(items) != len(scope) * 2 or len(keys) != len(items) or keys != {
            (identity, dataset) for identity in scope for dataset in ('TIMELINE', 'TRANSACTION')}:
        raise ValueError('Screening scope differs')
    selected = [r for r in items if r['review_state'] == 'HELD_UNRESOLVED'
                and set(r['review_blockers']) == {FLAG}]
    groups = defaultdict(Counter)
    examples = defaultdict(list)
    for index, item in enumerate(selected, 1):
        identity, dataset = item['identity'], item['dataset']
        metadata = scope[identity]
        if item['kind'] != metadata['kind']:
            raise ValueError('Screening identity kind differs')
        folder = source / identity / str(day)
        receipt, payload = verify_receipt(folder, plan_sha, identity, day)
        if receipt['files'] != item['source_files']:
            raise ValueError('Screened source receipt differs')
        values = payload[dataset]
        if dataset == 'TRANSACTION':
            values = ordered_pages(folder / 'requests.jsonl.gz', identity, day, values)
        date = str(day)
        quality = analyze(values, payload['DAY_reference'], metadata['kind'], int(metadata['type']),
                          dataset == 'TRANSACTION', reference_day=(int(date[:4]), int(date[4:6]), int(date[6:])))
        if FLAG not in quality['flags'] or not quality.get('reference_comparable'):
            raise ValueError('Volume hold does not reproduce')
        group_name = item['kind'] + ':' + dataset
        group = groups[group_name]
        group['volume_only'] += 1
        total = Decimal(quality['raw_volume_sum'])
        reference = Decimal(str(payload['DAY_reference'][0]['vol']))
        band = volume_band(total, reference)
        group[band] += 1
        price = quality['price_comparison']
        step = Decimal(quality['diagnostic_price_step'])
        four_prices = all(abs(Decimal(price[name])) <= step for name in
                          ('observed_first_minus_open', 'observed_last_minus_close', 'observed_max_minus_high', 'observed_min_minus_low'))
        if four_prices:
            group['observed_four_prices_within_one_step'] += 1
            group['four_prices_and_' + band] += 1
        if len(examples[group_name]) < 2:
            examples[group_name].append(dict(identity=identity, raw_detail_volume_sum=str(total),
                raw_day_volume=str(reference), raw_ratio=str(total / reference) if reference > 0 else None,
                price_differences=price, observed_four_prices_within_one_step=four_prices))
        if index % 500 == 0:
            print(json.dumps(dict(phase='INSPECTING_SAVED_SOURCE', completed=index, total=len(selected))), flush=True)
    return dict(status='TDX_DETAIL_VOLUME_ONLY_DIAGNOSTICS_NO_WRITES', production_writes=False,
                network_requests=0, day=day, screening_sha256=report['screening_sha256'],
                selected_units=len(selected), groups={k: dict(v) for k, v in sorted(groups.items())},
                examples=dict(examples),
                limitations='Raw volume ratios are diagnostic only: units and coverage are unconfirmed. '
                            'Bands are disjoint, not acceptance thresholds. Observed first/last and minute '
                            'extrema are not guaranteed exchange OHLC. No publication authorized.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-directory', type=Path, required=True)
    parser.add_argument('--screening-directory', type=Path, required=True)
    parser.add_argument('--day', type=int, required=True)
    parser.add_argument('--plan-sha256', required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.source_directory, args.screening_directory, args.day, args.plan_sha256),
                     ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
