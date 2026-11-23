"""Resume the pinned eight-symbol market pilot and an already-published control."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from historical.hikyuu.ingest.terminal_minute_chunk_bundle import load_chunk
from historical.hikyuu.ingest.preflight_terminal_minute import reconcile
from historical.hikyuu.ingest.publish_terminal_minute_chunk import ROOT, target_snapshot

sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json

DELIVERIES = Path('/data/projects/test_home/deliveries/historical/hikyuu_terminal_samples')
INVENTORY = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/holdings_minute_inventory/inventory_riihekfl/report.json'
SAMPLES = [
    ('600519.SH', '987bbc66ed42fffa9fbddd2fe16aadac99cfe874fb0b1a387e20519b134f28f3', 964, True),
    ('002523.SZ', 'dbbb5b7a7e41b2891e0838c96f1fc1fb334ed3731d22f16c037ed213d5a450a8', 964, False),
    ('301118.SZ', 'ec5299613cdcd1c3987da0c14e2f7ba33bf8b0eb5517c066dd42b71fdbe6e39d', 964, False),
    ('601009.SH', '77daf58b1667118a7cdfc191bccaa8f5ed0e229f10a7ca9fc5e9b7433d2b4d58', 964, False),
    ('688239.SH', '756f57806637b17eb3e8c75712d6800e51fe0cae77dffa1abeb7db6842d96c9d', 964, False),
    ('920339.BJ', '27993c6c638cfd87d551d4bb26799138b4d83cb7f800e39893d50c2af712dec0', 964, False),
    ('301636.SZ', 'a1a5c691080d5f76717222c34a64d540d51d959cd2f31e0c3b2713e32895ae6b', 0, False),
    ('603418.SH', '08c37c168317e84d815f8114a1e2e08fe4f7c5e8b954c1a245be350b71f7f3ef', 0, False),
    ('920028.BJ', '6e18dacabd0fc8a1e8c3f56ab46efcc88e49639acc28c3bc8f3e3ec4e7c66eb9', 0, False),
]


def preflight(samples, inventory, db):
    if inventory.get('status') != 'HOLDINGS_MINUTE_INVENTORY_NO_WRITES' or inventory.get('production_writes') is not False:
        raise ValueError('Invalid pilot inventory')
    symbols = [r['symbol'] for r in inventory['symbols']]
    if len(symbols) != len(set(symbols)) or set(symbols) != {r[0] for r in samples}:
        raise ValueError('Pilot inventory symbols do not match')
    results = []
    for code, digest, expected, control in samples:
        folder = DELIVERIES / ('sample_' + digest[:24])
        bundle, _, rows = load_chunk(folder, digest)
        if (bundle['code'], bundle['start'], bundle['end'], len(rows)) != (code, '20240301', '20240306', expected):
            raise ValueError('Unexpected sample identity, range, or count: ' + code)
        if rows:
            comparison = reconcile(rows, target_snapshot(db, bundle)['rows'])
            if comparison['conflicts']:
                raise ValueError('Conflicting existing minute keys: ' + code)
            if control and (comparison['missing'] or comparison['identical_rows'] != expected):
                raise ValueError('Previously published control does not match: ' + code)
            results.append(dict(code=code, source_rows=expected, missing=len(comparison['missing']),
                                identical=comparison['identical_rows'], control=control))
        else:
            results.append(dict(code=code, source_rows=0, status='EMPTY_SOURCE_NOT_ACCEPTED'))
    return results


def main():
    inventory_bytes = INVENTORY.read_bytes()
    inventory_hash = hashlib.sha256(inventory_bytes).hexdigest()
    inventory = json.loads(inventory_bytes)
    _, db = auth_and_db()
    checks = preflight(SAMPLES, inventory, db)
    root = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/market_minute_pilots'
    root.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='pilot_', dir=root))
    report = dict(status='PREFLIGHT_PASSED', production_writes=False, inventory_sha256=inventory_hash,
                  preflight=checks, completed=[], empty_sources=[r['code'] for r in checks if not r['source_rows']])
    durable_json(out / 'report.json', report)
    print(json.dumps(dict(status='PREFLIGHT_PASSED', symbols=len(checks),
                          empty_sources=report['empty_sources']), ensure_ascii=False), flush=True)
    for code, digest, expected, control in SAMPLES:
        if not expected:
            continue
        if hashlib.sha256(INVENTORY.read_bytes()).hexdigest() != inventory_hash:
            raise ValueError('Inventory changed during pilot; stop without retry')
        folder = DELIVERIES / ('sample_' + digest[:24])
        print(json.dumps(dict(event='PILOT_SYMBOL_STARTED', code=code, control=control)), flush=True)
        result = subprocess.run([sys.executable, '-u', '-m', 'historical.hikyuu.ingest.verify_and_publish_minute_chunk',
            '--sample', str(folder), '--bundle-sha256', digest, '--inventory', str(INVENTORY)],
            cwd=ROOT, text=True, capture_output=True)
        (out / (code + '.log')).write_text(result.stdout + result.stderr, encoding='utf-8')
        rows = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
        receipts = [r for r in rows if r.get('status') == 'MINUTE_CHUNK_VERIFIED']
        if result.returncode or len(receipts) != 1 or receipts[0].get('bundle_sha256') != digest:
            report.update(status='PILOT_STOPPED_REVIEW_REQUIRED', current_code=code, do_not_retry=True,
                          production_writes='UNKNOWN', log=str(out / (code + '.log')))
            durable_json(out / 'report.json', report)
            print(json.dumps(dict(status=report['status'], code=code, completed=len(report['completed']),
                                  log=report['log'], report=str(out / 'report.json')), ensure_ascii=False), flush=True)
            raise SystemExit(1)
        receipt = receipts[0]
        if control and (not receipt.get('replay') or receipt.get('inserted_rows') != 723 or receipt.get('production_writes') is not False):
            raise ValueError('Control was not a verified no-write replay; inspect before retry')
        summary = {k: receipt.get(k) for k in ('code', 'source_rows', 'identical_rows',
                   'encoding_loss_rows', 'source_quality_outlier_rows', 'production_writes', 'replay', 'report', 'ack_path')}
        summary['inserted_this_run'] = 0 if receipt.get('replay') else receipt['inserted_rows']
        report['completed'].append(summary)
        report['production_writes'] = any(r['production_writes'] for r in report['completed'])
        durable_json(out / 'report.json', report)
        print(json.dumps(dict(event='PILOT_SYMBOL_VERIFIED', **summary), ensure_ascii=False), flush=True)
    report['status'] = 'MARKET_MINUTE_PILOT_VERIFIED_EMPTY_SOURCES_RECORDED'
    durable_json(out / 'report.json', report)
    print(json.dumps(dict(status=report['status'], verified=len(report['completed']),
          empty_sources=report['empty_sources'], production_writes=report['production_writes'],
          cache_deleted=False, report=str(out / 'report.json')), ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
