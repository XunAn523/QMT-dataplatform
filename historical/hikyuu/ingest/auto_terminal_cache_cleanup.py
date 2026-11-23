"""ACK-driven cleanup of one complete, server-reconciled terminal cache file."""
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import posixpath
import tempfile
import time

from historical.hikyuu.ingest.collect_terminal_sample import FIELDS
from historical.hikyuu.ingest.inspect_terminal_cache_coverage import file_snapshot, rows_map
from historical.hikyuu.ingest.terminal_cache_ack import validate_ack
from historical.hikyuu.ingest.terminal_minute_cache_bundle import build_cache_bundle, load_cache_bundle
from historical.hikyuu.ingest.terminal_minute_schedule import digest, task_id
from historical.hikyuu.ingest.windows_cache_quarantine import CacheMissingBeforeMove, quarantine, delete_verified_quarantine


def snapshot_cache(api, data_dir, state, directory):
    code, market = state['code'].split('.')
    path = data_dir / market / '60' / (code + '.DAT')
    if not path.exists():
        return None
    before = file_snapshot(path)
    frame = api.get_local_data(FIELDS, [state['code']], period='1m', start_time='', end_time='',
        count=-1, dividend_type='none', fill_data=False, data_dir=str(data_dir)).get(state['code'])
    if frame is None or not set(FIELDS).issubset(frame.columns):
        raise ValueError('Unable to read full local minute cache')
    raw = frame.to_csv(index=True, index_label='source_index').encode('utf-8')
    rows = list(csv.DictReader(io.StringIO(raw.decode('utf-8-sig'))))
    if not rows:
        raise ValueError('Nonempty cache file has no decoded bars')
    if len(rows_map(rows)) != len(rows):
        raise ValueError('Duplicate cached keys')
    after = file_snapshot(path)
    report = dict(status='CACHE_COVERAGE_INSPECTED_NO_DELETION', production_writes=False,
        market_data_downloaded=False, cache_deleted=False, code=state['code'],
        cache_path=str(path), file_stable=before == after, file=after,
        bundle_sha256=state['bundle_sha256'], ack_verified=True, cached_rows=len(rows),
        limitation='Whole-file snapshot; delete only after server reconciliation and exclusive recheck.')
    files = build_cache_bundle(report, raw)
    directory.mkdir(parents=True, exist_ok=False)
    for name, payload in files.items():
        with (directory / name).open('xb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
    bundle_hash = hashlib.sha256(files['bundle.json']).hexdigest()
    load_cache_bundle(directory, bundle_hash)
    return dict(status='SNAPSHOT_SEALED', snapshot_dir=str(directory), snapshot_sha256=bundle_hash,
                expected_file=after, expected_path=str(path), cached_rows=len(rows))


def wait_cache_ack(sftp, remote_root, cache, code, stop, remote_read, *, timeout=900, interval=1):
    parent = posixpath.dirname(remote_root)
    ack_path = posixpath.join(parent, 'hikyuu_terminal_cache_acks', cache['snapshot_sha256']+'.json')
    notice_path = posixpath.join(parent, 'hikyuu_terminal_notices', cache['snapshot_sha256']+'.json')
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if stop.exists():
            raise RuntimeError('STOP requested; cache retained for resume')
        envelope = remote_read(sftp, ack_path)
        if envelope is not None:
            body = validate_ack(envelope, cache['snapshot_sha256'], code)
            if (body.get('cache_file') != cache['expected_file'] or body.get('rows') != cache['cached_rows']
                    or os.path.normcase(body.get('cache_path', '')) != os.path.normcase(cache['expected_path'])):
                raise ValueError('Cache ACK differs from sealed snapshot')
            return dict(cache, status='COVERAGE_CONFIRMED', coverage_ack=envelope,
                        coverage_ack_sha256=digest(envelope))
        notice = remote_read(sftp, notice_path)
        if notice is not None:
            if (notice.get('bundle_sha256') != cache['snapshot_sha256']
                    or notice.get('status') not in ('CACHE_COVERAGE_UNRESOLVED', 'CHUNK_REQUIRES_REVIEW')):
                raise ValueError('Unexpected cache notice')
            return dict(cache, status='DEFERRED', notice=notice)
        time.sleep(interval)
    raise TimeoutError('Cache confirmation not received; file retained for resume')


def advance_cache(api, sftp, remote_root, state, state_path, run_root, data_dir,
                  *, save_state, deliver, remote_read):
    if state.get('status') != 'ACK_VERIFIED':
        raise ValueError('Chunk ACK required before cache cleanup')
    cache = state.get('cache_cleanup')
    if cache and cache.get('status') in ('MOVE_PENDING_OR_ATTEMPTED', 'DELETE_PENDING_OR_ATTEMPTED', 'QUARANTINED'):
        raise ValueError('Interrupted cache operation requires reconciliation; do not repeat')
    if cache and cache.get('status') in ('CLEANED', 'NO_FILE', 'DEFERRED'):
        return state
    if cache is None:
        window = {'start': state['start'], 'end': state['end']}
        root = run_root / 'cache_evidence' / task_id(state['code'], window)
        root.mkdir(parents=True, exist_ok=True)
        directory = Path(tempfile.mkdtemp(prefix='snapshot_', dir=root))
        # snapshot_cache creates the actual child directory, never reuses a partial directory.
        directory = directory / 'data'
        try:
            cache = snapshot_cache(api, data_dir, state, directory)
        except (ValueError, OSError) as exc:
            state['cache_cleanup'] = dict(status='DEFERRED', reason=type(exc).__name__, error=str(exc))
            save_state(state_path, state)
            return state
        if cache is None:
            state['cache_cleanup'] = dict(status='NO_FILE')
            save_state(state_path, state)
            return state
        state['cache_cleanup'] = cache
        save_state(state_path, state)
    if cache['status'] == 'SNAPSHOT_SEALED':
        directory = Path(cache['snapshot_dir']).resolve(strict=True)
        if not directory.is_relative_to((run_root / 'cache_evidence').resolve()):
            raise ValueError('Cache snapshot outside task evidence root')
        snapshot, rows = load_cache_bundle(directory, cache['snapshot_sha256'])
        files = {name: (directory / name).read_bytes() for name in ('bundle.json', 'cache-snapshot.json', 'cache-raw.csv')}
        if deliver(sftp, remote_root, files) != cache['snapshot_sha256']:
            raise ValueError('Uploaded cache snapshot changed')
        cache['status'] = 'SNAPSHOT_DELIVERED'
        save_state(state_path, state)
    if cache['status'] == 'SNAPSHOT_DELIVERED':
        cache = wait_cache_ack(sftp, remote_root, cache, state['code'], run_root/'STOP', remote_read)
        state['cache_cleanup'] = cache
        save_state(state_path, state)
    if cache['status'] == 'DEFERRED':
        return state
    if cache['status'] == 'COVERAGE_CONFIRMED':
        directory = Path(cache['snapshot_dir'])
        if directory.is_symlink() or not directory.resolve(strict=True).is_relative_to((run_root / 'cache_evidence').resolve()):
            raise ValueError('Cache snapshot outside task evidence root')
        snapshot, _ = load_cache_bundle(directory, cache['snapshot_sha256'])
        if (snapshot['code'] != state['code'] or snapshot['file'] != cache['expected_file']
                or snapshot['cache_path'] != cache['expected_path']):
            raise ValueError('Cache snapshot changed before cleanup')
        parent = posixpath.dirname(remote_root)
        remote = posixpath.join(parent, 'hikyuu_terminal_cache_acks', cache['snapshot_sha256']+'.json')
        latest = remote_read(sftp, remote)
        if latest is None or digest(latest) != cache['coverage_ack_sha256']:
            raise ValueError('Confirmed cache ACK missing or changed')
        validate_ack(latest, cache['snapshot_sha256'], state['code'])
        path = Path(cache['expected_path'])
        code, market = state['code'].split('.')
        if os.path.normcase(str(path)) != os.path.normcase(str(data_dir / market / '60' / (code+'.DAT'))):
            raise ValueError('Cache path outside expected symbol and period')
        window = {'start': state['start'], 'end': state['end']}
        quarantine_dir = run_root / 'cache_quarantine' / task_id(state['code'], window)
        quarantine_dir.mkdir(parents=True, exist_ok=True)
        name = code + '.DAT.' + cache['snapshot_sha256'][:16] + '.quarantine'
        cache.update(status='MOVE_PENDING_OR_ATTEMPTED', quarantine=str(quarantine_dir / name))
        save_state(state_path, state)
        try:
            quarantine(path, quarantine_dir, cache['expected_file'], destination_name=name)
        except CacheMissingBeforeMove as exc:
            cache.update(status='DEFERRED', reason='CACHE_MISSING_BEFORE_MOVE', error=str(exc))
            save_state(state_path, state)
            return state
        except (OSError, ValueError) as exc:
            # A verified rename failure with no quarantine and an intact original
            # can be deferred even if the terminal updated the file meanwhile.
            if not (quarantine_dir / name).exists() and path.is_file():
                observed = file_snapshot(path)
                cache.update(status='DEFERRED', reason=type(exc).__name__, error=str(exc),
                             retained_file=observed)
                save_state(state_path, state)
                return state
            raise
        cache['status'] = 'QUARANTINED'
        save_state(state_path, state)
        cache['status'] = 'DELETE_PENDING_OR_ATTEMPTED'
        save_state(state_path, state)
        deleted = delete_verified_quarantine(quarantine_dir / name, cache['expected_file'])
        cache.update(status='CLEANED', deleted_bytes=deleted['bytes'])
        state['cache_deleted'] = True
        save_state(state_path, state)
        # Only the snapshot export is deleted here; the immutable server copy remains.
        raw = Path(cache['snapshot_dir']) / 'cache-raw.csv'
        if raw.is_symlink() or hashlib.sha256(raw.read_bytes()).hexdigest() != json.loads(
                (raw.parent / 'bundle.json').read_text())['files']['cache-raw.csv']['sha256']:
            raise ValueError('Cache snapshot export changed; preserved')
        raw.unlink()
        cache['snapshot_export_deleted'] = True
        save_state(state_path, state)
    return state
