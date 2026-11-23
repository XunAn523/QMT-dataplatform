"""Publish only the five reviewed ETF/index symbol-days with exact readback."""
import csv
import hashlib
import io
import json
from pathlib import Path
import sys
import uuid

from historical.hikyuu.ingest.compare_market_asset_overlap import DELIVERY
from historical.hikyuu.ingest.diagnose_minute_amount import diagnose
from historical.hikyuu.ingest.diagnose_minute_opening_gaps import diagnose_opening_gaps
from historical.hikyuu.ingest.preflight_terminal_minute import reconcile
from historical.hikyuu.ingest.publish_first_terminal_minute import client_readback
from historical.hikyuu.ingest.publish_terminal_minute_chunk import target_snapshot
from historical.hikyuu.ingest.verify_market_asset_samples import SAMPLES as SINGLE_SAMPLES
from historical.hikyuu.ingest.verify_terminal_isolated import load_bundle

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json
from test_qmt_isolated import BASE

ASSET_REPORT = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/market_asset_minute/verify_6_h544to/report.json'
CONTROL = BASE / 'terminal-asset-first-20240306'
SCOPE = [('510300.SH', 'etf'), ('159915.SZ', 'etf'), ('000001.SH', 'index'),
         ('399001.SZ', 'index'), ('899050.BJ', 'index')]


def validate_receipt(report, code, digest, category):
    if category not in ('etf', 'index'):
        raise ValueError('Unknown asset class')
    if report.get('status') != 'ASSET_SAMPLES_RECORDED_NO_WRITES' or report.get('production_writes') is not False:
        raise ValueError('Source-value proof is not complete')
    matches = [r for r in report.get('samples', []) if r.get('code') == code]
    if (len(matches) != 1 or matches[0].get('category') != category
            or matches[0].get('status') != 'ISOLATED_READBACK_AND_PREFLIGHT_PASSED'
            or matches[0].get('bundle_sha256') != digest or matches[0].get('encoding_loss_rows') != 0):
        raise ValueError('Source-value sample proof mismatch')
    proof_path = Path(matches[0]['rehearsal'])
    root = (ROOT / 'artifacts/historical/hikyuu/terminal_acceptance').resolve()
    proof_path = proof_path.resolve(strict=True)
    if root not in proof_path.parents:
        raise ValueError('Unexpected isolated proof location')
    proof = json.loads(proof_path.read_text(encoding='utf-8'))
    if (proof.get('status') != 'SAMPLE_NO_RECOVER_ROUNDTRIP_PASSED' or proof.get('bundle_sha256') != digest
            or proof.get('production_writes') is not False or proof.get('scratch_removed') is not True
            or proof.get('rows') != 241 or proof.get('rows_by_table') != {'min_k': 241}):
        raise ValueError('Isolated Hikyuu proof does not match the sample')


def prepare_sample(code, category, asset_report):
    if (code, category) not in SCOPE:
        raise ValueError('Asset is outside the reviewed sample scope')
    digest = next(d for c, kind, d in SINGLE_SAMPLES if c == code and kind == category)
    validate_receipt(asset_report, code, digest, category)
    folder = DELIVERY / ('sample_' + digest[:24])
    bundle, expected = load_bundle(folder, digest)
    if (bundle['code'], bundle['day'], len(expected['min_k'])) != (code, '20240306', 241):
        raise ValueError('Source identity/date/count mismatch')
    source = expected['min_k']
    rows = source
    return dict(code=code, category=category, digest=digest, folder=folder, bundle=bundle,
                rows=rows, source_rows=source, target_bundle=dict(code=code, start='20240306', end='20240306'))


def check_target(db, sample):
    code, market = sample['code'].split('.')
    identity = db.rows("SELECT type FROM hku_base.stock WHERE market='" + market + "' AND code='" + code + "'")
    expected_type = 5 if sample['category'] == 'etf' else 2
    if len(identity) != 1 or int(identity[0]['type']) != expected_type:
        raise ValueError('Asset type or identity changed: ' + sample['code'])
    current = target_snapshot(db, sample['target_bundle'])
    comparison = reconcile(sample['rows'], current['rows'])
    if comparison['conflicts'] or comparison['target_only_rows']:
        raise ValueError('Existing symbol-day conflicts or extra rows; preserve and review')
    return current, comparison


def publish_one(db, auth, sample, control, read_client=client_readback):
    if control.is_symlink() or control.parent.resolve() != CONTROL.resolve():
        raise ValueError('Unsafe sample control directory')
    control.mkdir(parents=True, exist_ok=True)
    control.chmod(0o755)
    marker, receipt_path = control / 'insert-attempt.json', control / 'completed.json'
    current, comparison = check_target(db, sample)
    if marker.exists():
        attempt = json.loads(marker.read_text(encoding='utf-8'))
        if (attempt.get('status') != 'VERIFIED' or attempt.get('bundle_sha256') != sample['digest']
                or attempt.get('volume_policy') != 'SOURCE_UNCHANGED'
                or not receipt_path.is_file() or comparison['missing']):
            raise ValueError('Existing write attempt needs review; do not resend')
        receipt = json.loads(receipt_path.read_text(encoding='utf-8'))
        if (receipt.get('status') != 'ASSET_SAMPLE_PUBLISHED_VERIFIED'
                or receipt.get('bundle_sha256') != sample['digest']
                or receipt.get('volume_policy') != 'SOURCE_UNCHANGED'):
            raise ValueError('Existing receipt differs')
        return dict(receipt, replay=True, production_writes=False, inserted_this_run=0)
    raw = (sample['folder'] / '1m-raw.csv').read_bytes()
    if hashlib.sha256(raw).hexdigest() != sample['bundle']['files']['1m-raw.csv']['sha256']:
        raise ValueError('Raw sample changed after preflight')
    source_records = list(csv.DictReader(io.StringIO(raw.decode('utf-8-sig'))))
    quality = dict(opening_gap_diagnostic=diagnose_opening_gaps(source_records),
                   volume_policy='SOURCE_UNCHANGED',
                   source_bundle_sha256=sample['digest'])
    if sample['category'] == 'etf':
        quality['amount_volume_diagnostic'] = diagnose(source_records, include_all=True)
    durable_json(control / 'source-quality.json', quality)
    durable_json(control / 'target-before.json', current)
    again, again_comparison = check_target(db, sample)
    if again != current or again_comparison != comparison:
        raise ValueError('Target changed during preflight')
    _, reloaded = load_bundle(sample['folder'], sample['digest'])
    reloaded_rows = reloaded['min_k']
    if reloaded_rows != sample['rows']:
        raise ValueError('Source changed during preflight')
    query_id = 'terminal-asset-pilot-' + uuid.uuid4().hex
    durable_json(marker, dict(status='INSERT_PENDING_OR_ATTEMPTED', query_id=query_id,
                              bundle_sha256=sample['digest'], code=sample['code'],
                              missing_rows=len(comparison['missing']), volume_policy='SOURCE_UNCHANGED'))
    if comparison['missing']:
        sql = ('INSERT INTO hku_data.min_k (market,code,date,open,high,low,close,amount,volume) '
               'FORMAT JSONEachRow\n' + ''.join(json.dumps(r, allow_nan=False) + '\n' for r in comparison['missing']))
        db.request(sql, write=True, query_id=query_id)
    after, checked = check_target(db, sample)
    if (after['table'] != current['table'] or after['columns'] != current['columns']
            or checked['missing'] or checked['conflicts'] or checked['target_only_rows']
            or checked['identical_rows'] != len(sample['rows'])):
        raise ValueError('Post-write SQL reconciliation failed; do not resend')
    client_dir = control / 'client-readback'
    client_dir.mkdir(mode=0o700)
    read_client(auth, sample['bundle'], sample['rows'], client_dir)
    receipt = dict(status='ASSET_SAMPLE_PUBLISHED_VERIFIED', code=sample['code'], category=sample['category'],
        day='20240306', bundle_sha256=sample['digest'], source_rows=len(sample['rows']),
        inserted_rows=len(comparison['missing']), identical_rows=comparison['identical_rows'],
        volume_policy='SOURCE_UNCHANGED',
        client_readback=True, production_writes=bool(comparison['missing']), cache_deleted=False,
        query_id=query_id, replay=False)
    durable_json(receipt_path, receipt)
    durable_json(marker, dict(status='VERIFIED', query_id=query_id, bundle_sha256=sample['digest'],
                              volume_policy='SOURCE_UNCHANGED'))
    return dict(receipt, inserted_this_run=receipt['inserted_rows'])


def main():
    import fcntl
    asset_report = json.loads(ASSET_REPORT.read_text(encoding='utf-8'))
    samples = [prepare_sample(code, category, asset_report) for code, category in SCOPE]
    auth, db = auth_and_db()
    if CONTROL.is_symlink() or CONTROL.parent.resolve() != BASE.resolve():
        raise ValueError('Unsafe asset pilot control root')
    CONTROL.mkdir(parents=True, exist_ok=True)
    CONTROL.chmod(0o755)
    with (BASE / 'minute-production-writer.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # Review all five targets before the first production write.
        for sample in samples:
            _, comparison = check_target(db, sample)
            directory = CONTROL / sample['code'].replace('.', '_')
            if directory.is_symlink():
                raise ValueError('Unsafe sample control directory')
            marker = directory / 'insert-attempt.json'
            if marker.exists():
                prior = json.loads(marker.read_text(encoding='utf-8'))
                if (prior.get('status') != 'VERIFIED' or prior.get('bundle_sha256') != sample['digest']
                        or prior.get('volume_policy') != 'SOURCE_UNCHANGED'
                        or not (directory / 'completed.json').is_file() or comparison['missing']):
                    raise ValueError('Prior asset attempt needs review before any new writes')
        for sample in samples:
            control = CONTROL / sample['code'].replace('.', '_')
            print(json.dumps(dict(event='ASSET_PILOT_STARTED', code=sample['code'])), flush=True)
            try:
                # Recheck source bundle immediately before each publication.
                fresh = prepare_sample(sample['code'], sample['category'], asset_report)
                if fresh['digest'] != sample['digest'] or fresh['rows'] != sample['rows']:
                    raise ValueError('Source sample changed')
                receipt = publish_one(db, auth, fresh, control)
            except Exception as exc:
                print(json.dumps(dict(status='ASSET_PILOT_STOPPED_REQUIRES_REVIEW', code=sample['code'],
                    error_type=type(exc).__name__, error=str(exc), do_not_retry=True,
                    control=str(control)), ensure_ascii=False), flush=True)
                raise SystemExit(1) from None
            print(json.dumps(dict(event='ASSET_PILOT_VERIFIED', **receipt), ensure_ascii=False), flush=True)
    print(json.dumps(dict(status='ASSET_PILOT_VERIFIED', symbols=len(samples),
        cache_deleted=False, report_directory=str(CONTROL))), flush=True)


if __name__ == '__main__':
    main()
