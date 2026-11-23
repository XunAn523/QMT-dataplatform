"""Run a lossless isolated volume-unit trial for the three reviewed indexes."""
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from historical.hikyuu.ingest.compare_market_asset_overlap import DELIVERY, SAMPLES, target_rows
from historical.hikyuu.ingest.index_volume_units import TRIAL_CODES, normalized_index_minute
from historical.hikyuu.ingest.verify_terminal_isolated import load_bundle

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json

EVIDENCE = ROOT / ('artifacts/historical/hikyuu/terminal_acceptance/tdx_index_units/'
                   'compare_h_5ywbhn/report.json')


def validate_evidence(evidence):
    if evidence.get('status') != 'TDX_INDEX_COMPARISON_NO_WRITES' or evidence.get('production_writes') is not False:
        raise ValueError('TDX unit evidence is incomplete')
    rows = evidence.get('samples', [])
    expected = {(code, day) for code in TRIAL_CODES for day in ('20240306', '20240307')}
    if len(rows) != len(expected) or {(r['code'], r['day']) for r in rows} != expected:
        raise ValueError('TDX unit evidence does not cover six pinned samples')
    hashes = {(code, day): digest for code, day, digest in SAMPLES}
    for row in rows:
        if (row.get('bundle_sha256') != hashes[(row['code'], row['day'])]
                or row.get('tdx_error') is not None or row.get('tdx_volume') is None
                or row.get('terminal_to_tdx') is None or row.get('stored_to_tdx') is None
                or not 99 <= row['terminal_to_tdx'] <= 101
                or not 0.999 <= row['stored_to_tdx'] <= 1.001):
            raise ValueError('TDX unit evidence changed or no longer supports the trial')


def main():
    evidence_bytes = EVIDENCE.read_bytes()
    validate_evidence(json.loads(evidence_bytes))
    _, db = auth_and_db()
    base = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/index_volume_unit_trial'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='trial_', dir=base))
    report = dict(status='INDEX_VOLUME_UNIT_TRIAL_STARTED', production_writes=False,
        evidence_sha256=hashlib.sha256(evidence_bytes).hexdigest(), samples=[],
        limitations=['Candidate for three sampled indices only; no universal unit inference',
                     'Source values are retained; client volume = source volume / 100, without rounding',
                     'No production write or historic value replacement'])
    durable_json(out / 'report.json', report)
    for code, day, digest in SAMPLES:
        if code not in TRIAL_CODES or day != '20240306':
            continue
        folder = DELIVERY / ('sample_' + digest[:24])
        bundle, expected = load_bundle(folder, digest)
        if (bundle['code'], bundle['day']) != (code, day):
            raise ValueError('Source identity changed')
        source = expected['min_k']
        converted = normalized_index_minute(code, source)
        daily = target_rows(db, 'day_k', code, day)
        if len(daily) != 1 or not int(daily[0]['volume']):
            raise ValueError('Missing or ambiguous daily index baseline')
        converted_total = sum(r['volume'] for r in converted)
        original_total = sum(r['volume'] for r in source)
        if converted_total * 100 != original_total:
            raise ValueError('Index conversion lost source precision')
        print(json.dumps(dict(event='INDEX_UNIT_TRIAL_STARTED', code=code)), flush=True)
        process = subprocess.run([sys.executable, '-u', '-m', 'historical.hikyuu.ingest.verify_terminal_isolated',
            '--sample', str(folder), '--bundle-sha256', digest, '--index-volume-trial'],
            cwd=ROOT, capture_output=True, text=True)
        log = out / (code + '.log')
        log.write_text(process.stdout + process.stderr, encoding='utf-8')
        paths = [line[8:] for line in process.stdout.splitlines() if line.startswith('REPORT: ')]
        if process.returncode or len(paths) != 1:
            print(json.dumps(dict(status='INDEX_UNIT_TRIAL_FAILED_NO_WRITES', code=code, log=str(log))), flush=True)
            raise SystemExit(1)
        proof_path = Path(paths[0]).resolve(strict=True)
        proof = json.loads(proof_path.read_text(encoding='utf-8'))
        if (proof.get('status') != 'INDEX_VOLUME_UNIT_TRIAL_PASSED'
                or proof.get('bundle_sha256') != digest or proof.get('production_writes') is not False
                or proof.get('scratch_removed') is not True or proof.get('index_volume_divisor') != 100
                or proof.get('rows_by_table') != {'min_k': len(converted)}):
            raise ValueError('Index trial receipt mismatch')
        item = dict(code=code, source_rows=len(source), volume_divisor=100,
                    source_volume=str(Decimal(original_total) / 1000),
                    trial_client_volume=str(Decimal(converted_total) / 1000),
                    existing_daily_client_volume=str(Decimal(int(daily[0]['volume'])) / 1000),
                    relative_to_daily=round(converted_total / int(daily[0]['volume']), 6),
                    precision_preserved=True, rehearsal=str(proof_path))
        report['samples'].append(item)
        durable_json(out / 'report.json', report)
        print(json.dumps(dict(event='INDEX_UNIT_TRIAL_RESULT', **item), ensure_ascii=False), flush=True)
    if {r['code'] for r in report['samples']} != TRIAL_CODES:
        raise ValueError('Index trial coverage incomplete')
    report['status'] = 'INDEX_VOLUME_UNIT_ISOLATED_TRIAL_PASSED'
    durable_json(out / 'report.json', report)
    print(json.dumps(dict(status=report['status'], samples=len(report['samples']),
                          production_writes=False, report=str(out / 'report.json'))), flush=True)


if __name__ == '__main__':
    main()
