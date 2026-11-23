"""Read pinned localization artifacts; no network, SDK or database access."""
import argparse
from collections import Counter, defaultdict
from decimal import Decimal
import gzip
import json
from pathlib import Path
import tempfile

from prepare_hikyuu_detail_market_release import BASE
from review_hikyuu_detail_mapping import read, sha
from probe_hikyuu_detail_market_day import save

PINNED = {
    'outside-records.jsonl.gz': '8c4083d804bafded6291a873fe6dfd9e3de635e354fbd6a6340d9c2d11ebd3fe',
    'index-quantity-hypotheses.json': 'a221fbb5eb5b90afcc26298c910778b8c939a95a745fc547d7910cefad8e1604',
}


def summarize(records, hypotheses):
    counts = defaultdict(Counter)
    residuals = []
    pilots = defaultdict(Counter)
    for row in records:
        group = row['kind'] + ':' + row['dataset']
        raw = row['raw']
        volume = Decimal(str(raw['vol']))
        if not volume.is_finite(): raise ValueError('Nonfinite quantity')
        label = 'ZERO' if volume == 0 else ('POSITIVE' if volume > 0 else 'NEGATIVE')
        counts[group][label] += 1
        if row['identity'] in ('BJ920799', 'SH511880'):
            pilots[row['identity']][label + ':direction=' + str(raw.get('buyorsell'))] += 1
        if row['kind'] == 'INDEX' or volume != 0:
            # All residuals, including zero-volume index rows, with neighboring source records.
            residuals.append(row)
    exceptions = []
    totals = Counter()
    for row in hypotheses:
        scale = '10000' if row['dataset'] == 'TIMELINE' else '100'
        totals[row['dataset']] += 1
        ratio = row.get('ratios', {}).get(scale)
        if ratio is None or abs(Decimal(ratio) - 1) > Decimal('.001'):
            exceptions.append(row)
    return dict(outside_by_quantity={k:dict(v) for k,v in counts.items()},
                pilot_outside_by_quantity={k:dict(v) for k,v in pilots.items()},
                residual_records=residuals, index_quantity_sessions=dict(totals),
                index_amount_hypothesis_exceptions=exceptions,
                threshold='ABS_RATIO_MINUS_ONE_GT_0.001_DIAGNOSTIC_ONLY',
                direction_8_meaning='UNKNOWN_IN_REVIEWED_HIKYUU_TRANSRECORD',
                source_quality_approved=False, units_confirmed=False)


def run(root):
    report = read(root/'report.json')
    if report.get('status') != 'TDX_DETAIL_DIFFERENCES_LOCALIZED_NO_WRITES':
        raise ValueError('Require completed localization')
    for name, digest in PINNED.items():
        if report['output_sha256'].get(name) != digest or sha((root/name).read_bytes()) != digest:
            raise ValueError('Pinned localization changed: ' + name)
    with gzip.open(root/'outside-records.jsonl.gz', 'rt', encoding='utf-8') as stream:
        result = summarize((json.loads(line) for line in stream), read(root/'index-quantity-hypotheses.json'))
    return dict(status='TDX_DETAIL_RESIDUALS_REVIEWED_NO_WRITES', production_writes=False,
                network_requests=0, input_sha256=PINNED, **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--localization-directory', required=True, type=Path)
    args = parser.parse_args()
    parent = BASE/'detail_residual_review_20261027'
    parent.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=parent))
    try:
        result = run(args.localization_directory)
    except Exception as exc:
        result = dict(status='TDX_DETAIL_RESIDUAL_REVIEW_STOPPED_NO_WRITES', production_writes=False,
                      network_requests=0, error_type=type(exc).__name__, error=str(exc))
    result['report_directory'] = str(output)
    save(output/'report.json', result)
    print(json.dumps(result, ensure_ascii=False), flush=True)
    if 'error' in result: raise SystemExit(1)


if __name__ == '__main__': main()
