"""Verify pinned ETF/index evidence in isolated Hikyuu and preflight target keys."""
import csv
from decimal import Decimal
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from historical.hikyuu.ingest.verify_terminal_isolated import load_bundle
from historical.hikyuu.ingest.preflight_terminal_minute import preflight

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json

DELIVERY = Path('/data/projects/test_home/deliveries/historical/hikyuu_terminal_samples')
SAMPLES = [
    ('510300.SH', 'etf', 'f7f01c7dc6e44cba8eed213577c429bf95a1d65fe1248d51a73c3e88351565fd'),
    ('159915.SZ', 'etf', '57714fb8a8280869fc7bd05dd4356b0d0e101a4486f13cc9b50187cbc9963a60'),
    ('000001.SH', 'index', '024cb6ae30eb7c7104d80d535239d36b88da415f2483c8e56c496f4e8cfbce5a'),
    ('399001.SZ', 'index', 'ca82c21ea03bb0ed61b77a0d59229eec5952df0a75d7b1ef3ba3803575759b73'),
    ('899050.BJ', 'index', '7bfbff572d46717703278b12099eb6f160b1ff1ed19cd052ff9b732d390131e4'),
]


def unit_evidence(raw):
    result = dict(evaluated=0, zero_volume_or_amount=0, shares_1=0, shares_100=0)
    for row in csv.DictReader(io.StringIO(raw.decode('utf-8-sig'))):
        amount, volume = Decimal(row['amount']), Decimal(row['volume'])
        if amount <= 0 or volume <= 0:
            result['zero_volume_or_amount'] += 1
            continue
        result['evaluated'] += 1
        low, high = Decimal(row['low']), Decimal(row['high'])
        for scale in (1, 100):
            result['shares_' + str(scale)] += low <= amount / (volume * scale) <= high
    return result


def validate_sample(folder, digest, code):
    bundle, expected = load_bundle(folder, digest)
    if (bundle['code'], bundle['day'], set(expected)) != (code, '20240306', {'min_k'}):
        raise ValueError('Sample identity differs')
    source = json.loads((folder / 'source-manifest.json').read_text(encoding='utf-8'))
    parameters = source['parameters']
    if (parameters.get('dividend_type') != 'none' or parameters.get('fill_data') is not False
            or source.get('database_written') is not False or source.get('cache_deleted') is not False):
        raise ValueError('Unexpected source collection parameters')
    raw = (folder / '1m-raw.csv').read_bytes()
    report = json.loads((folder / 'candidate-report.json').read_text(encoding='utf-8'))
    periods = report['periods']
    if len(periods) != 1 or periods[0]['period'] != '1m':
        raise ValueError('Unexpected candidate periods')
    return expected, unit_evidence(raw), len(periods[0]['encoding_losses'])


def validate_rehearsal(report, digest, rows):
    if (report.get('status') != 'SAMPLE_NO_RECOVER_ROUNDTRIP_PASSED'
            or report.get('bundle_sha256') != digest or report.get('production_writes') is not False
            or report.get('scratch_removed') is not True or report.get('rows') != rows
            or report.get('rows_by_table') != {'min_k': rows}):
        raise ValueError('Isolated Hikyuu receipt mismatch')


def main():
    # Check every evidence bundle before starting any containers.
    samples = []
    for code, category, digest in SAMPLES:
        folder = DELIVERY / ('sample_' + digest[:24])
        expected, units, losses = validate_sample(folder, digest, code)
        samples.append((code, category, digest, folder, expected, units, losses))
    _, db = auth_and_db()
    base = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/market_asset_minute'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='verify_', dir=base))
    report = dict(status='STARTED_NO_WRITES', production_writes=False, samples=[],
        limitations=['Unit fit is diagnostic; it does not prove ETF or index business units',
                     'One date per instrument does not establish all-market availability or accuracy',
                     'Source price/amount/volume are preserved; no interpolation or adjustment'])
    durable_json(out / 'report.json', report)
    for code, category, digest, folder, expected, units, losses in samples:
        print(json.dumps(dict(event='ASSET_SAMPLE_CHECKING', code=code, category=category)), flush=True)
        log = out / (code + '.log')
        try:
            result = subprocess.run([sys.executable, '-u', '-m', 'historical.hikyuu.ingest.verify_terminal_isolated',
                '--sample', str(folder), '--bundle-sha256', digest], cwd=ROOT, text=True, capture_output=True)
            log.write_text(result.stdout + result.stderr, encoding='utf-8')
            paths = [line[8:] for line in result.stdout.splitlines() if line.startswith('REPORT: ')]
            if result.returncode or len(paths) != 1:
                raise ValueError('Isolated readback failed; see sample log')
            rehearsal = Path(paths[0]).resolve(strict=True)
            validate_rehearsal(json.loads(rehearsal.read_text(encoding='utf-8')), digest, len(expected['min_k']))
            current = preflight(db, folder, digest, rehearsal)
            if current['conflicts']:
                raise ValueError('Existing target contains conflicting keys')
            detail = dict(code=code, category=category, status='ISOLATED_READBACK_AND_PREFLIGHT_PASSED',
                source_rows=len(expected['min_k']), encoding_loss_rows=losses, unit_evidence=units,
                existing_rows=current['target_rows'], missing_rows=len(current['missing']),
                identical_rows=current['identical_rows'], target_only_rows=current['target_only_rows'],
                rehearsal=str(rehearsal), bundle_sha256=digest)
        except Exception as exc:
            detail = dict(code=code, category=category, status='SAMPLE_REQUIRES_REVIEW',
                          error_type=type(exc).__name__, error=str(exc), log=str(log))
        report['samples'].append(detail)
        durable_json(out / 'report.json', report)
        print(json.dumps(dict(event='ASSET_SAMPLE_RESULT', **detail), ensure_ascii=False), flush=True)
    passed = sum(item['status'] == 'ISOLATED_READBACK_AND_PREFLIGHT_PASSED' for item in report['samples'])
    report['status'] = 'ASSET_SAMPLES_RECORDED_NO_WRITES' if passed == len(samples) else 'ASSET_SAMPLES_REQUIRE_REVIEW_NO_WRITES'
    durable_json(out / 'report.json', report)
    print(json.dumps(dict(status=report['status'], passed=passed, total=len(samples),
                          production_writes=False, report=str(out / 'report.json'))), flush=True)
    if passed != len(samples):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
