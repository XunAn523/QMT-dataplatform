"""Publish one pinned terminal stock-day to an empty official minute target."""
import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import uuid

from historical.hikyuu.ingest.preflight_terminal_minute import preflight
from historical.hikyuu.ingest.diagnose_minute_amount import diagnose
from historical.hikyuu.ingest.verify_terminal_isolated import load_bundle

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json
from test_qmt_isolated import BASE, PYTHON, WORKER, compare_client


def sample_quality(sample, bundle_hash):
    payload = (sample / 'bundle.json').read_bytes()
    if hashlib.sha256(payload).hexdigest() != bundle_hash:
        raise ValueError('Bundle changed while recording quality')
    meta = json.loads(payload)['files']['1m-raw.csv']
    raw = (sample / '1m-raw.csv').read_bytes()
    if len(raw) != meta['bytes'] or hashlib.sha256(raw).hexdigest() != meta['sha256']:
        raise ValueError('Raw file changed while recording quality')
    data = diagnose(list(csv.DictReader(io.StringIO(raw.decode('utf-8-sig')))), include_all=True)
    data.update(bundle_sha256=bundle_hash, raw_sha256=meta['sha256'],
                policy='SOURCE_VALUES_PRESERVED_DIAGNOSTIC_NOT_A_CORRECTION')
    return data


def publish(db, auth, sample, bundle_hash, rehearsal, pinned, control, client):
    """Single-send path: uncertain attempts always require separate reconciliation."""
    current = preflight(db, sample, bundle_hash, rehearsal)
    if pinned != current or pinned['status'] != 'MINUTE_BATCH_PREFLIGHT_NO_WRITES':
        raise ValueError('Preflight changed; generate a new plan')
    if pinned['target_rows'] or pinned['conflicts'] or pinned['target_only_rows']:
        raise ValueError('First batch requires empty symbol-day target')
    bundle, expected = load_bundle(sample, bundle_hash)
    rows = expected['min_k']
    if not rows or rows != pinned['missing']:
        raise ValueError('Candidate differs from pinned missing rows')
    control.mkdir(parents=True, exist_ok=True)
    marker = control / 'insert-attempt.json'
    if marker.exists():
        raise ValueError('Existing attempt requires reconciliation; do not resend')
    quality = sample_quality(sample, bundle_hash)
    durable_json(control / 'source-quality.json', quality)
    query_id = 'terminal-first-minute-' + uuid.uuid4().hex
    durable_json(marker, dict(status='INSERT_PENDING_OR_ATTEMPTED', query_id=query_id,
        bundle_sha256=bundle_hash, code=bundle['code'], day=bundle['day'], rows=len(rows)))
    sql = ('INSERT INTO hku_data.min_k (market,code,date,open,high,low,close,amount,volume) '
           'FORMAT JSONEachRow\n' + ''.join(json.dumps(r, allow_nan=False) + '\n' for r in rows))
    db.request(sql, write=True, query_id=query_id)
    after = preflight(db, sample, bundle_hash, rehearsal)
    if (after['table'] != pinned['table'] or after['columns'] != pinned['columns']
            or after['target_before'] != rows or after['missing'] or after['conflicts']
            or after['target_only_rows']):
        raise ValueError('Readback differs after insert; do not resend')
    client(auth, bundle, rows, control)
    receipt = dict(status='FIRST_TERMINAL_MINUTE_PUBLISHED_VERIFIED', production_writes=True,
        code=bundle['code'], day=bundle['day'], rows=len(rows), query_id=query_id,
        bundle_sha256=bundle_hash, client_readback=True, cache_deleted=False,
        quality_outlier_rows=quality['outliers'], quality_evidence='source-quality.json')
    durable_json(control / 'completed.json', receipt)
    durable_json(marker, dict(receipt, status='VERIFIED'))
    return receipt


def client_readback(auth, bundle, rows, out):
    from datetime import datetime, timedelta
    import pwd
    owner = pwd.getpwnam('xuanling')
    os.chown(out, owner.pw_uid, owner.pw_gid)
    code, market = bundle['code'].split('.')
    day = datetime.strptime(bundle['day'], '%Y%m%d')
    payload = dict(host='127.0.0.1', port=9000, user=auth['usr'], password=auth['pwd'],
        out=str(out), symbols=[[market, code]], tables=['min_k'],
        start=int(day.strftime('%Y%m%d')+'0000'),
        end=int((day+timedelta(days=1)).strftime('%Y%m%d')+'0000'))
    result = subprocess.run(['sudo', '-n', '-H', '-u', 'xuanling', str(PYTHON), '-c', WORKER],
                            input=json.dumps(payload), capture_output=True, text=True, timeout=300)
    log = result.stdout + result.stderr
    if auth['pwd']:
        log = log.replace(auth['pwd'], '[REDACTED]')
    (out / 'client.log').write_text(log)
    if result.returncode:
        raise ValueError('Native client failed after write; do not resend')
    compare_client({'min_k': rows}, json.loads((out / 'client-rows.json').read_text()))


def main():
    import fcntl
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', required=True, type=Path)
    parser.add_argument('--bundle-sha256', required=True)
    parser.add_argument('--rehearsal', required=True, type=Path)
    parser.add_argument('--preflight', required=True, type=Path)
    args = parser.parse_args()
    sample, rehearsal, plan = (p.resolve(strict=True) for p in (args.sample, args.rehearsal, args.preflight))
    pinned = json.loads(plan.read_text())
    bundle, _ = load_bundle(sample, args.bundle_sha256)
    code = bundle['code'].replace('.', '_')
    control = BASE / 'terminal-minute-first' / (code + '_' + bundle['day'])
    lock_path = BASE / 'minute-production-writer.lock'
    auth, db = auth_and_db()
    with lock_path.open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        receipt = publish(db, auth, sample, args.bundle_sha256, rehearsal, pinned, control, client_readback)
    print(json.dumps(dict(receipt, report=str(control / 'completed.json')), ensure_ascii=False))


if __name__ == '__main__':
    main()
