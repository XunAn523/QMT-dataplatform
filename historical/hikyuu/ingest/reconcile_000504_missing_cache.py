"""Record the reviewed missing 000504 cache without retrying its uncertain move."""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import socket

from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state, save_state
from historical.hikyuu.ingest.terminal_cache_ack import validate_ack as validate_cache_ack
from historical.hikyuu.ingest.terminal_minute_ack import digest, validate_ack as validate_chunk_ack
from historical.hikyuu.ingest.terminal_minute_cache_bundle import load_cache_bundle
from historical.hikyuu.ingest.terminal_minute_schedule import task_id

SHA = '579ab228f75c337b973cb603afc7c24ddae45b8b642084ae330772920d722330'
CODE = '000504.SZ'
WINDOW = {'start': '20221001', 'end': '20221231'}
REASON = 'PRIOR_MOVE_OUTCOME_UNKNOWN_FILES_MISSING'


def same_path(a, b):
    return os.path.normcase(os.path.abspath(str(a))) == os.path.normcase(os.path.abspath(str(b)))


def reconcile(root, data_dir):
    root, data_dir = Path(root), Path(data_dir)
    if not (root / 'STOP').is_file():
        raise ValueError('STOP marker required')
    task = root / 'tasks' / (task_id(CODE, WINDOW) + '.json')
    raw = task.read_bytes()
    state = load_state(task)
    cache = state.get('cache_cleanup') or {}
    if cache.get('status') == 'DEFERRED' and cache.get('reason') == REASON:
        backup = Path(cache['recovery_backup'])
        if (backup.is_symlink() or not backup.is_file() or not backup.resolve().is_relative_to((root/'recovery').resolve())
                or hashlib.sha256(backup.read_bytes()).hexdigest() != cache['recovery_backup_sha256']):
            raise ValueError('Recovery backup missing or changed')
        return dict(status='MISSING_CACHE_ALREADY_RECORDED', backup=str(backup), production_writes=False)
    if (state.get('code') != CODE or state.get('status') != 'ACK_VERIFIED'
            or state.get('start') != WINDOW['start'] or state.get('end') != WINDOW['end']
            or cache.get('status') != 'MOVE_PENDING_OR_ATTEMPTED'):
        raise ValueError('Unexpected task or cache state')
    chunk_body = state.get('server_ack')
    if not isinstance(chunk_body, dict):
        raise ValueError('Missing original chunk acknowledgement')
    chunk_envelope = {'data': chunk_body, 'sha256': digest(chunk_body)}
    if state.get('ack_sha256') != digest(chunk_envelope):
        raise ValueError('Chunk acknowledgement changed')
    validate_chunk_ack(chunk_envelope, state['bundle_sha256'], CODE, WINDOW['start'], WINDOW['end'], state['source_rows'])
    envelope = cache.get('coverage_ack')
    if not isinstance(envelope, dict) or cache.get('coverage_ack_sha256') != digest(envelope):
        raise ValueError('Cache acknowledgement changed')
    ack = validate_cache_ack(envelope, cache['snapshot_sha256'], CODE)
    evidence = Path(cache['snapshot_dir'])
    if evidence.is_symlink() or not evidence.resolve(strict=True).is_relative_to((root/'cache_evidence').resolve()):
        raise ValueError('Cache evidence outside run')
    snapshot, rows = load_cache_bundle(evidence, cache['snapshot_sha256'])
    original = Path(cache['expected_path'])
    quarantine = Path(cache['quarantine'])
    name = '000504.DAT.' + cache['snapshot_sha256'][:16] + '.quarantine'
    expected_quarantine = root/'cache_quarantine'/task_id(CODE, WINDOW)/name
    if (not same_path(original, data_dir/'SZ'/'60'/'000504.DAT')
            or not same_path(quarantine, expected_quarantine)
            or snapshot.get('code') != CODE or snapshot.get('file') != cache['expected_file']
            or not same_path(snapshot.get('cache_path', ''), original)
            or snapshot.get('bundle_sha256') != state['bundle_sha256']
            or ack.get('cache_file') != cache['expected_file'] or not same_path(ack.get('cache_path', ''), original)
            or ack.get('rows') != len(rows)):
        raise ValueError('Cache evidence, acknowledgement or path differs')
    if os.path.lexists(original) or os.path.lexists(quarantine):
        raise ValueError('Original or quarantine exists; do not change task state')
    backup_root = root/'recovery'
    backup_root.mkdir(parents=True, exist_ok=True)
    if backup_root.is_symlink():
        raise ValueError('Unexpected recovery directory')
    raw_hash = hashlib.sha256(raw).hexdigest()
    backup = backup_root/(task.stem + '-' + raw_hash + '.json')
    try:
        with backup.open('xb') as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
    except FileExistsError:
        if backup.is_symlink() or backup.read_bytes() != raw:
            raise ValueError('Existing recovery backup differs')
    if (task.read_bytes() != raw or os.path.lexists(original) or os.path.lexists(quarantine)
            or not (root/'STOP').is_file()):
        raise ValueError('Task, file or STOP marker changed during reconciliation')
    cache.update(status='DEFERRED', reason=REASON, recovery_backup=str(backup), recovery_backup_sha256=raw_hash)
    save_state(task, state)
    return dict(status='MISSING_CACHE_RECORDED_FOR_REVIEW', backup=str(backup),
                snapshot_rows=len(rows), production_writes=False, cache_deleted_by_recovery=False)


def main():
    import msvcrt
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--terminal', type=Path, required=True)
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run only on designated terminal host')
    repo = Path(__file__).resolve().parents[3]
    root = repo/'artifacts/historical/hikyuu/terminal_market_backfill'/SHA
    data_dir = args.terminal.resolve(strict=True)/'datadir'
    locks = [root/'runner.lock'] + sorted((root/'symbol_locks').glob('*.lock'))
    with ExitStack() as stack:
        for path in locks:
            stream = stack.enter_context(path.open('a+b'))
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            stack.callback(msvcrt.locking, stream.fileno(), msvcrt.LK_UNLCK, 1)
        result = reconcile(root, data_dir)
    print(json.dumps(result, ensure_ascii=True), flush=True)


if __name__ == '__main__':
    main()
