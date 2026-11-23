"""One-time chunk acceptance: isolated native readback followed by journaled publish."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from historical.hikyuu.ingest.terminal_minute_chunk_bundle import load_chunk

ROOT = Path(__file__).resolve().parents[3]


def check_rehearsal(report, digest, count):
    if (report.get('status') != 'CHUNK_NO_RECOVER_ROUNDTRIP_PASSED'
            or report.get('bundle_sha256') != digest or report.get('production_writes') is not False
            or report.get('scratch_removed') is not True or report.get('rows') != count
            or report.get('rows_by_table') != {'min_k': count}):
        raise ValueError('Isolated chunk receipt is incomplete or mismatched')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', type=Path, required=True)
    parser.add_argument('--bundle-sha256', required=True)
    parser.add_argument('--inventory', type=Path, required=True)
    args = parser.parse_args()
    sample, inventory = args.sample.resolve(strict=True), args.inventory.resolve(strict=True)
    _, _, rows = load_chunk(sample, args.bundle_sha256)
    if not rows:
        raise ValueError('Empty source cannot be accepted as complete')
    inventory_hash = hashlib.sha256(inventory.read_bytes()).hexdigest()
    base = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/chunk_workflows'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='workflow_', dir=base))
    started_publish = False
    try:
        check = subprocess.run([sys.executable, '-u', '-m', 'historical.hikyuu.ingest.verify_terminal_isolated',
            '--chunk', '--sample', str(sample), '--bundle-sha256', args.bundle_sha256],
            capture_output=True, text=True, cwd=ROOT)
        (out / 'isolated.log').write_text(check.stdout + check.stderr, encoding='utf-8')
        reports = [line[8:] for line in check.stdout.splitlines() if line.startswith('REPORT: ')]
        if check.returncode or len(reports) != 1:
            raise ValueError('Isolated client readback failed; see isolated.log')
        proof_path = Path(reports[0]).resolve(strict=True)
        proof = json.loads(proof_path.read_text())
        check_rehearsal(proof, args.bundle_sha256, len(rows))
        print(json.dumps(dict(status=proof['status'], rows=proof['rows'], report=str(proof_path))), flush=True)
        started_publish = True
        result = subprocess.run([sys.executable, '-u', '-m', 'historical.hikyuu.ingest.publish_terminal_minute_chunk',
            '--sample', str(sample), '--bundle-sha256', args.bundle_sha256,
            '--inventory', str(inventory), '--inventory-sha256', inventory_hash],
            capture_output=True, text=True, cwd=ROOT)
        (out / 'publish.log').write_text(result.stdout + result.stderr, encoding='utf-8')
        if result.returncode:
            raise ValueError('Chunk publish stopped; inspect publish.log and attempt marker before retry')
        receipts = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
        if len(receipts) != 1 or receipts[0].get('status') != 'MINUTE_CHUNK_VERIFIED':
            raise ValueError('Publish receipt unavailable; do not blindly rerun')
        print(json.dumps(receipts[0], ensure_ascii=False), flush=True)
    except Exception as exc:
        print(json.dumps(dict(status='CHUNK_WORKFLOW_STOPPED', error=str(exc),
            production_writes='UNKNOWN' if started_publish else False,
            do_not_rerun=started_publish, log_directory=str(out)), ensure_ascii=False), flush=True)
        raise SystemExit(1) from None


if __name__ == '__main__':
    main()
