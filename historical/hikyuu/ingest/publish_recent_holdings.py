"""Reconcile an exact, hash-pinned recent holdings delivery into the official table."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import time

from historical.hikyuu.ingest.recent_holdings_contract import FIRST, LAST, SYMBOLS
from historical.hikyuu.ingest.run_terminal_minute_worker import BASE, DELIVERY, auth_and_db, load_chunk, process_one


def validate_plan(raw, sha):
    if not re.fullmatch(r'[0-9a-f]{64}', sha) or hashlib.sha256(raw).hexdigest() != sha:
        raise ValueError('Recent holdings plan hash mismatch')
    plan = json.loads(raw)
    if (plan.get('schema') != 'holdings-recent-20261103-v1' or (plan.get('first'), plan.get('last')) != (FIRST, LAST)
            or plan.get('period') != '1m' or plan.get('adjustment') != 'none' or plan.get('fill_data') is not False
            or plan.get('volume_policy') != 'SOURCE_UNCHANGED'):
        raise ValueError('Recent holdings plan contract mismatch')
    entries = plan.get('entries', [])
    if len(entries) != 26 or [e.get('code') for e in entries] != sorted(SYMBOLS):
        raise ValueError('Recent holdings universe differs')
    for entry in entries:
        status, rows = entry.get('status'), entry.get('rows')
        if type(rows) is not int or rows < 0 or status not in ('DELIVERED', 'EMPTY_SOURCE_UNRESOLVED', 'ENCODING_LOSS_REVIEW'):
            raise ValueError('Invalid capture entry')
        if status == 'DELIVERED' and (rows == 0 or not re.fullmatch(r'[0-9a-f]{64}', str(entry.get('sha256', '')))):
            raise ValueError('Invalid delivered entry')
        if status == 'EMPTY_SOURCE_UNRESOLVED' and rows != 0:
            raise ValueError('Invalid empty entry')
    return entries


def main():
    import fcntl
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-sha256', required=True)
    args = parser.parse_args()
    sha = args.plan_sha256
    if not re.fullmatch(r'[0-9a-f]{64}', sha):
        raise ValueError('Invalid plan hash')
    path = DELIVERY/('holdings-recent-' + sha + '.json')
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
        raise ValueError('Invalid recent holdings delivery plan')
    entries = validate_plan(path.read_bytes(), sha)
    first = json.loads((BASE/'terminal-minute-first/600519_SH_20240306/completed.json').read_text())
    if first.get('bundle_sha256') != '0b98c078bd3b558338626addddadfbb3bc54a1525970eb7f234d349c916ef1ec':
        raise ValueError('First batch receipt differs')
    control = BASE/'terminal-holdings-recent'/sha
    control.mkdir(parents=True, exist_ok=True)
    _, db = auth_and_db()
    results = []
    with (control/'publisher.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for index, entry in enumerate(entries, 1):
            code, status = entry['code'], entry['status']
            if status == 'DELIVERED':
                digest = entry['sha256']
                folder = DELIVERY/('sample_' + digest[:24])
                bundle, manifest, rows = load_chunk(folder, digest)
                if (bundle.get('schema') != 'hikyuu-terminal-minute-holdings-recent-v1'
                        or bundle.get('code') != code or (bundle.get('start'), bundle.get('end')) != (FIRST, LAST)
                        or len(rows) != entry['rows'] or manifest['candidate']['encoding_loss_rows']):
                    raise ValueError('Recent delivery differs from pinned capture')
                for attempt in range(180):
                    status = process_one(db, folder, digest, SYMBOLS, first, control_root=control/'chunks')
                    if status != 'LOCK_BUSY':
                        break
                    time.sleep(1)
                if status not in ('ACK_VERIFIED', 'ALREADY_ACKED'):
                    raise ValueError('Recent publication needs review: ' + code + ' ' + status)
            results.append(dict(code=code, status=status, source_rows=entry['rows']))
            if index % 5 == 0 or index == len(entries):
                print(json.dumps(dict(status='PUBLISH_PROGRESS', completed=index, total=len(entries))), flush=True)
        output = control/'summary.json'
        data = dict(status='RECENT_HOLDINGS_PROCESSED_COVERAGE_NOT_VERIFIED', first=FIRST, last=LAST,
                    plan_sha256=sha, volume_policy='SOURCE_UNCHANGED', cache_deleted=False, results=results)
        from hikyuu_daily_incremental import durable_json
        durable_json(output, data)
        counts = {}
        for result in results:
            counts[result['status']] = counts.get(result['status'], 0) + 1
        print(json.dumps(dict(status=data['status'], counts=counts, cache_deleted=False,
                              report=str(output))), flush=True)


if __name__ == '__main__':
    main()
