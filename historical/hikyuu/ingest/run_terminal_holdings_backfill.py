"""Windows producer: reverse-month 1m capture, SFTP delivery and verified ACKs."""
import argparse
import errno
import hashlib
import json
import os
from pathlib import Path
import posixpath
import shutil
import socket
import stat
import tempfile
import time
import uuid

from historical.hikyuu.ingest.collect_terminal_minute_chunk import process
from historical.hikyuu.ingest.collect_terminal_sample import verify_connection
from historical.hikyuu.ingest.terminal_minute_ack import validate_ack
from historical.hikyuu.ingest.terminal_minute_chunk_bundle import bundle_files
from historical.hikyuu.ingest.terminal_minute_schedule import acknowledge, digest, make_plan, task_id
from historical.hikyuu.ingest.upload_terminal_sample import check_remote

RUN_NAME = 'holdings_20261102_20200101_20240306_v1'
DISK_RESERVE = 20 * 1024**3
CACHE_GROUP_SIZE = 6


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name('.' + uuid.uuid4().hex + '.tmp')
    try:
        with tmp.open('x', encoding='utf-8') as stream:
            json.dump(value, stream, ensure_ascii=False, sort_keys=True, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def save_state(path, state):
    save(path, dict(data=state, sha256=digest(state)))


def load_state(path):
    wrapper = json.loads(path.read_text(encoding='utf-8'))
    if wrapper.get('sha256') != digest(wrapper.get('data')):
        raise ValueError('Task state integrity failure')
    return wrapper['data']


def remote_read(sftp, path):
    try:
        info = sftp.lstat(path)
    except IOError as exc:
        if exc.errno == errno.ENOENT:
            return None
        raise
    import stat
    if not stat.S_ISREG(info.st_mode) or info.st_size > 65536:
        raise ValueError('Unexpected server response file')
    with sftp.open(path, 'rb') as stream:
        data = stream.read(65537)
    if len(data) != info.st_size:
        raise ValueError('Server response changed while reading')
    return json.loads(data)


def deliver(sftp, remote_root, files):
    if posixpath.basename(remote_root) != 'qmt_kline':
        raise ValueError('Unexpected SFTP root')
    parent = posixpath.join(posixpath.dirname(remote_root), 'hikyuu_terminal_samples')
    bundle_hash = hashlib.sha256(files['bundle.json']).hexdigest()
    final = posixpath.join(parent, 'sample_' + bundle_hash[:24])
    try:
        sftp.lstat(final)
    except IOError as exc:
        if exc.errno != errno.ENOENT:
            raise
        temp = final + '.partial-' + uuid.uuid4().hex
        sftp.mkdir(temp, mode=0o750)
        for name, content in files.items():
            with sftp.open(posixpath.join(temp, name), 'wb') as stream:
                stream.write(content)
        check_remote(sftp, temp, files)
        sftp.rename(temp, final)
    check_remote(sftp, final, files)
    return bundle_hash


def response_paths(remote_root, bundle_hash):
    base = posixpath.dirname(remote_root)
    return (posixpath.join(base, 'hikyuu_terminal_acks', bundle_hash + '.json'),
            posixpath.join(base, 'hikyuu_terminal_notices', bundle_hash + '.json'))


def publish_completion(sftp, remote_root, plan, result):
    if result['status'] not in ('RUN_FINISHED_WITH_UNRESOLVED', 'RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED'):
        return None
    if sum(result['counts'].values()) != len(plan['symbols']) * len(plan['windows']):
        raise ValueError('Completion notice requires all planned tasks accounted for')
    parent = posixpath.join(posixpath.dirname(remote_root), 'hikyuu_terminal_samples')
    target = posixpath.join(parent, 'holdings_20261102_done.json')
    notice = dict(schema='hikyuu-terminal-run-done-v1', plan_sha256=digest(plan),
                  total_tasks=len(plan['symbols']) * len(plan['windows']), **result)
    payload = json.dumps(notice, sort_keys=True, ensure_ascii=False).encode('utf-8')
    existing = remote_read(sftp, target)
    if existing is not None:
        if existing != notice:
            raise ValueError('Existing completion notice differs')
        return target
    temporary = target + '.partial-' + uuid.uuid4().hex
    with sftp.open(temporary, 'wb') as stream:
        stream.write(payload)
    if remote_read(sftp, temporary) != notice:
        raise ValueError('Completion notice transfer changed')
    sftp.rename(temporary, target)
    if remote_read(sftp, target) != notice:
        raise ValueError('Completion notice verification failed')
    return target


def await_result(sftp, remote_root, state, stop_file, *, timeout=900, interval=1):
    ack_path, notice_path = response_paths(remote_root, state['bundle_sha256'])
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if stop_file.exists():
            raise RuntimeError('STOP requested; delivered chunk retained for resume')
        ack = remote_read(sftp, ack_path)
        if ack is not None:
            return acknowledge(state, ack)
        notice = remote_read(sftp, notice_path)
        if notice is not None:
            if (notice.get('bundle_sha256') != state['bundle_sha256']
                    or notice.get('status') not in ('CHUNK_REQUIRES_REVIEW', 'EMPTY_SOURCE_UNRESOLVED')):
                raise ValueError('Invalid server notice')
            return dict(state, status='REVIEW_REQUIRED', server_notice=notice)
        time.sleep(interval)
    raise TimeoutError('ACK not received; delivered chunk retained for resume')


def seed_verified_task(plan, state_root, manifest_path, upload_path, sftp, remote_root):
    manifest_path, upload_path = manifest_path.resolve(strict=True), upload_path.resolve(strict=True)
    if manifest_path.parent != upload_path.parent:
        raise ValueError('Seed upload receipt and manifest are from different directories')
    source = json.loads(manifest_path.read_text(encoding='utf-8'))
    upload = json.loads(upload_path.read_text(encoding='utf-8'))
    files = bundle_files(manifest_path)
    sha = hashlib.sha256(files['bundle.json']).hexdigest()
    if upload.get('status') != 'SAMPLE_SFTP_VERIFIED_NOT_IMPORTED' or upload.get('bundle_sha256') != sha:
        raise ValueError('Seed upload receipt mismatch')
    window = dict(start=source['start'], end=source['end'])
    if source['code'] not in plan['symbols'] or window not in plan['windows']:
        raise ValueError('Seed is outside frozen plan')
    ack_path, _ = response_paths(remote_root, sha)
    envelope = remote_read(sftp, ack_path)
    if envelope is None:
        raise ValueError('Seed ACK is unavailable')
    task = dict(status='DELIVERED', code=source['code'], **window,
                source_rows=source['source_rows'], bundle_sha256=sha, seed=True)
    task = acknowledge(task, envelope)
    path = state_root / (task_id(source['code'], window) + '.json')
    if path.exists():
        old = load_state(path)
        # Later cleanup adds fields to the seed state; retain those fields on
        # resume while checking the immutable, server-verified seed identity.
        if any(old.get(key) != value for key, value in task.items() if key != 'cache_deleted'):
            raise ValueError('Existing seed state differs')
        task = old
    else:
        save_state(path, task)
    return task


def clean_acknowledged_exports(state, state_path, run_root):
    """Remove only this task's exported copies after ACK, never terminal .DAT cache."""
    if state.get('status') != 'ACK_VERIFIED':
        raise ValueError('Export cleanup requires a verified ACK')
    if state.get('seed'):
        return state  # The manually captured seed is outside this runner's ownership.
    if state.get('export_cleanup', {}).get('status') == 'VERIFIED':
        return state
    manifest = Path(state['manifest'])
    window = {'start': state['start'], 'end': state['end']}
    task_root = (run_root / 'chunks' / task_id(state['code'], window)).resolve()
    if (manifest.is_symlink() or not manifest.is_file() or manifest.parent.is_symlink()
            or manifest.resolve().parent.parent != task_root
            or not manifest.parent.name.startswith('attempt_')):
        raise ValueError('Unsafe export cleanup path')
    source = json.loads(manifest.read_text(encoding='utf-8'))
    if (source['code'], source['start'], source['end'], source['source_rows']) != (
            state['code'], state['start'], state['end'], state['source_rows']):
        raise ValueError('Cleanup manifest identity mismatch')
    expected = {'1m-raw.csv': source['raw_sha256'],
                'min_k-candidate.jsonl': source['candidate']['sha256']}
    cleanup = state.get('export_cleanup')
    if cleanup is None:
        files = bundle_files(manifest)
        if hashlib.sha256(files['bundle.json']).hexdigest() != state['bundle_sha256']:
            raise ValueError('Cleanup bundle does not match verified ACK')
        cleanup = dict(status='STARTED', expected=expected, deleted=[])
        state = dict(state, export_cleanup=cleanup)
        save_state(state_path, state)
    elif cleanup.get('expected') != expected or cleanup.get('status') != 'STARTED':
        raise ValueError('Unexpected export cleanup state')
    # Check the complete remaining set before unlinking any file.
    for name, expected_hash in expected.items():
        path = manifest.parent / name
        if name in cleanup['deleted']:
            if path.exists() or path.is_symlink():
                raise ValueError('Previously deleted export reappeared')
            continue
        if (path.is_symlink() or not path.is_file()
                or getattr(path.stat(follow_symlinks=False), 'st_file_attributes', 0) & 0x400
                or path.resolve().parent != manifest.resolve().parent
                or hashlib.sha256(path.read_bytes()).hexdigest() != expected_hash):
            raise ValueError('Export missing, changed or linked; cleanup stopped')
    for name, expected_hash in expected.items():
        if name in cleanup['deleted']:
            continue
        path = manifest.parent / name
        if path.is_symlink() or hashlib.sha256(path.read_bytes()).hexdigest() != expected_hash:
            raise ValueError('Export changed during cleanup')
        path.unlink()
        cleanup['deleted'].append(name)
        save_state(state_path, state)
    cleanup['status'] = 'VERIFIED'
    save_state(state_path, state)
    return state


def run(api, sftp, remote_root, plan, run_root, terminal_root, *, data_dir=None, expected_sample=None):
    state_root = run_root / 'tasks'
    quarter = plan.get('window_policy') == 'MARKET_QUARTER_92_V1'
    group_size = plan.get('cache_group_size', CACHE_GROUP_SIZE)
    if type(group_size) is not int or not 1 <= group_size <= CACHE_GROUP_SIZE:
        raise ValueError('Invalid cache group size')
    states = {'ACK_VERIFIED': 0, 'EMPTY_UNRESOLVED': 0, 'REVIEW_REQUIRED': 0}
    if quarter:
        states['PRE_LISTING_EXCLUDED'] = 0
    cache_counts = {'CLEANED': 0, 'NO_FILE': 0, 'DEFERRED': 0, 'COVERED_BY_GROUP': 0}
    pending_cache = []
    deferred_anchor = None

    def flush_cache():
        nonlocal deferred_anchor
        if not pending_cache:
            return
        from historical.hikyuu.ingest.auto_terminal_cache_cleanup import advance_cache
        state, path = pending_cache[-1]
        updated = advance_cache(api, sftp, remote_root, state, path, run_root, data_dir,
            save_state=save_state, deliver=deliver, remote_read=remote_read)
        result = updated['cache_cleanup']
        status = result['status']
        if status not in ('CLEANED', 'NO_FILE', 'DEFERRED'):
            raise ValueError('Cache group did not reach a final state')
        if quarter and status == 'DEFERRED':
            deferred_anchor = path.name
        cache_counts[status] += 1
        for earlier, earlier_path in pending_cache[:-1]:
            earlier['cache_cleanup'] = dict(
                status='DEFERRED' if status == 'DEFERRED' else 'COVERED_BY_GROUP',
                anchor_task=path.name, anchor_status=status,
                snapshot_sha256=result.get('snapshot_sha256'))
            save_state(earlier_path, earlier)
            cache_counts[earlier['cache_cleanup']['status']] += 1
        pending_cache.clear()

    def queue_terminal_cache(state, path):
        nonlocal deferred_anchor
        if data_dir is None:
            return
        status = state.get('cache_cleanup', {}).get('status')
        if status in cache_counts:
            if quarter and status == 'DEFERRED':
                flush_cache()
                deferred_anchor = state['cache_cleanup'].get('anchor_task') or path.name
            cache_counts[status] += 1
            return
        if quarter and deferred_anchor and status is None:
            state['cache_cleanup'] = dict(status='DEFERRED', reason='PRIOR_SYMBOL_CACHE_UNRESOLVED',
                                          anchor_task=deferred_anchor)
            save_state(path, state)
            cache_counts['DEFERRED'] += 1
            return
        if status is not None:
            # Resume an interrupted cache operation on its own; never replace it
            # with another anchor or repeat a pending move/delete blindly.
            flush_cache()
            pending_cache.append((state, path))
            flush_cache()
            return
        pending_cache.append((state, path))
        if len(pending_cache) >= group_size:
            flush_cache()
    for code in plan['symbols']:
        deferred_anchor = plan.get('prior_cache_deferred_anchor')
        if deferred_anchor is not None and (not quarter or not isinstance(deferred_anchor, str)):
            raise ValueError('Invalid prior cache review anchor')
        for index, window in enumerate(plan['windows']):
            if index % 15 == 0 and not plan.get('quiet_symbols'):
                print(json.dumps(dict(status='BACKFILL_PROGRESS', code=code,
                                      window=index + 1, total_windows=len(plan['windows']),
                                      start=window['start'], end=window['end']), ensure_ascii=False), flush=True)
            if (run_root / 'STOP').exists():
                return dict(status='STOPPED_BY_USER', counts=states)
            if shutil.disk_usage(terminal_root).free < DISK_RESERVE:
                return dict(status='STOPPED_DISK_RESERVE', counts=states)
            path = state_root / (task_id(code, window) + '.json')
            state = load_state(path) if path.exists() else dict(status='PENDING', code=code, **window)
            if (state.get('code'), state.get('start'), state.get('end')) != (code, window['start'], window['end']):
                raise ValueError('Persisted task identity mismatch')
            floor = plan.get('beijing_floors', {}).get(code) if quarter else None
            if floor and window['end'] < floor:
                if state['status'] not in ('PENDING', 'PRE_LISTING_EXCLUDED'):
                    raise ValueError('Prior task conflicts with Beijing listing boundary')
                state.update(status='PRE_LISTING_EXCLUDED', exchange_start=floor)
                save_state(path, state)
                states['PRE_LISTING_EXCLUDED'] += 1
                continue
            status = state['status']
            if status == 'ACK_VERIFIED':
                ack_path, _ = response_paths(remote_root, state['bundle_sha256'])
                ack = remote_read(sftp, ack_path)
                if ack is None:
                    raise ValueError('Previously verified server ACK is missing')
                ack_body = validate_ack(ack, state['bundle_sha256'], code, window['start'], window['end'], state['source_rows'])
                if digest(ack) != state.get('ack_sha256') or ack_body != state.get('server_ack'):
                    raise ValueError('Previously verified server ACK changed')
                state = clean_acknowledged_exports(state, path, run_root)
                queue_terminal_cache(state, path)
                states[status] += 1
                continue
            if status in ('EMPTY_UNRESOLVED', 'REVIEW_REQUIRED'):
                states[status] += 1
                continue
            if status in ('PENDING', 'COLLECTING'):
                task_root = run_root / 'chunks' / task_id(code, window)
                task_root.mkdir(parents=True, exist_ok=True)
                attempt = Path(tempfile.mkdtemp(prefix='attempt_', dir=task_root))
                state = dict(state, status='COLLECTING', attempt=str(attempt))
                save_state(path, state)
                try:
                    if quarter:
                        effective = max(window['start'], floor) if floor else window['start']
                        captured = process(api, code, window['start'], window['end'], attempt,
                                           market_quarter=True, effective_start=effective)
                    else:
                        captured = process(api, code, window['start'], window['end'], attempt)
                    save(attempt / 'manifest.json', captured)
                except (ConnectionError, TimeoutError, OSError):
                    # Do not misclassify a terminal or disk failure as 1,326 empty windows.
                    raise
                except Exception as exc:
                    status = ('EMPTY_UNRESOLVED' if str(exc) == 'Missing source response; do not infer empty history'
                              else 'REVIEW_REQUIRED')
                    state.update(status=status, reason=type(exc).__name__, message=str(exc))
                    save_state(path, state)
                    states[status] += 1
                    continue
                if expected_sample is not None:
                    observed = dict(raw_sha256=captured['raw_sha256'],
                        candidate_sha256=captured['candidate']['sha256'], source_rows=captured['source_rows'])
                    if observed != expected_sample:
                        state.update(status='REVIEW_REQUIRED', reason='PARALLEL_SOURCE_DIFFERS_FROM_SERIAL',
                                     serial_sample=expected_sample, parallel_sample=observed)
                        save_state(path, state)
                        states['REVIEW_REQUIRED'] += 1
                        continue
                if captured['status'] == 'EMPTY_SOURCE_NOT_ACCEPTED':
                    state.update(status='EMPTY_UNRESOLVED', source_rows=0)
                    save_state(path, state)
                    states['EMPTY_UNRESOLVED'] += 1
                    continue
                if quarter and captured['candidate']['encoding_loss_rows']:
                    state.update(status='REVIEW_REQUIRED', reason='SOURCE_ENCODING_LOSS',
                                 manifest=str(attempt / 'manifest.json'),
                                 encoding_loss_rows=captured['candidate']['encoding_loss_rows'])
                    save_state(path, state)
                    states['REVIEW_REQUIRED'] += 1
                    continue
                if quarter and sum((attempt / name).stat().st_size for name in
                                   ('1m-raw.csv', 'min_k-candidate.jsonl')) > 20 * 1024 * 1024:
                    state.update(status='REVIEW_REQUIRED', reason='CHUNK_TOO_LARGE',
                                 manifest=str(attempt / 'manifest.json'))
                    save_state(path, state)
                    states['REVIEW_REQUIRED'] += 1
                    continue
                manifest = attempt / 'manifest.json'
                files = bundle_files(manifest)
                state.update(status='SEALED', manifest=str(manifest), source_rows=captured['source_rows'],
                             bundle_sha256=hashlib.sha256(files['bundle.json']).hexdigest())
                save_state(path, state)
                status = 'SEALED'
            if status == 'SEALED':
                manifest = Path(state['manifest']).resolve(strict=True)
                if not manifest.is_relative_to((run_root / 'chunks').resolve()):
                    raise ValueError('Task manifest outside batch directory')
                files = bundle_files(manifest)
                if hashlib.sha256(files['bundle.json']).hexdigest() != state['bundle_sha256']:
                    raise ValueError('Sealed source changed')
                if deliver(sftp, remote_root, files) != state['bundle_sha256']:
                    raise ValueError('Uploaded bundle changed')
                state['status'] = 'DELIVERED'
                save_state(path, state)
                status = 'DELIVERED'
            if status == 'DELIVERED':
                state = await_result(sftp, remote_root, state, run_root / 'STOP')
                save_state(path, state)
                if state['status'] == 'ACK_VERIFIED':
                    state = clean_acknowledged_exports(state, path, run_root)
                    queue_terminal_cache(state, path)
                states[state['status']] += 1
                continue
            raise ValueError('Unexpected task status: ' + status)
        flush_cache()
        if not plan.get('quiet_symbols'):
            print(json.dumps(dict(status='SYMBOL_FINISHED', code=code, counts=states), ensure_ascii=False), flush=True)
    return dict(status='RUN_FINISHED_WITH_UNRESOLVED' if states['EMPTY_UNRESOLVED'] or states['REVIEW_REQUIRED'] or cache_counts['DEFERRED']
                else 'RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED', counts=states,
                cache_cleanup_counts=cache_counts if data_dir is not None else None,
                cache_deferred_anchor=deferred_anchor,
                trading_day_completeness_verified=False)


def main():
    import msvcrt
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expected-host', required=True)
    parser.add_argument('--terminal', type=Path, required=True)
    parser.add_argument('--metadata', type=Path, required=True)
    parser.add_argument('--seed-manifest', type=Path, required=True)
    parser.add_argument('--seed-upload', type=Path, required=True)
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != args.expected_host.casefold() or args.expected_host.casefold() != 'xuanling07':
        raise ValueError('Run on designated Windows host')
    root = args.terminal.resolve(strict=True)
    metadata = json.loads(args.metadata.resolve(strict=True).read_text(encoding='utf-8'))
    plan = make_plan(metadata)
    repo = Path(__file__).resolve().parents[3]
    trial = repo / 'artifacts/historical/hikyuu/terminal_cache_cleanup_trial/600519_0e0ed08aba93615c/state.json'
    trial_bytes = trial.read_bytes()
    proof = json.loads(trial_bytes)
    if (proof.get('status') != 'CACHE_TRIAL_VERIFIED' or proof.get('production_writes') is not False
            or proof.get('cache_deleted') is not True or proof.get('quarantined_file_deleted') is not True
            or proof.get('snapshot_sha256') != '0e0ed08aba93615c8d14b10f0b6f369c561b6d542a1efe21a7b7514efc3f92cb'
            or proof.get('reacquired_rows') != 241):
        raise ValueError('Successful live terminal cache cleanup trial is required')
    plan['cache_trial_sha256'] = hashlib.sha256(trial_bytes).hexdigest()
    run_root = repo / 'artifacts/historical/hikyuu/terminal_minute_backfill' / RUN_NAME
    run_root.mkdir(parents=True, exist_ok=True)
    plan_path = run_root / 'plan.json'
    envelope = dict(data=plan, sha256=digest(plan))
    if plan_path.exists() and json.loads(plan_path.read_text(encoding='utf-8')) != envelope:
        raise ValueError('Frozen batch plan changed')
    if not plan_path.exists():
        save(plan_path, envelope)
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp, _redact
    config = config_from_environment(os.environ)
    if posixpath.basename(config.remote_root) != 'qmt_kline':
        raise ValueError('Unexpected remote root')
    ssh = sftp = api = None
    with (run_root / 'runner.lock').open('a+b') as lock:
        lock.seek(0, os.SEEK_END)
        if lock.tell() == 0:
            lock.write(b'0')
            lock.flush()
        lock.seek(0)
        try:
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            raise ValueError('Backfill runner already active') from None
        try:
            from xtquant import xtdata
            api = xtdata
            connection = verify_connection(api, root)
            ssh, sftp = connect_sftp(config)
            seed_verified_task(plan, run_root / 'tasks', args.seed_manifest, args.seed_upload, sftp, config.remote_root)
            # Exercise the complete capture/SQL/ACK/cache pipeline once before
            # proceeding automatically; this month follows the verified March seed.
            pilot_window = {'start': '20240201', 'end': '20240229'}
            if '600519.SH' not in plan['symbols'] or pilot_window not in plan['windows']:
                raise ValueError('Expected initial pilot is absent from frozen plan')
            pilot_plan = dict(plan, symbols=['600519.SH'], windows=[pilot_window])
            print(json.dumps(dict(status='AUTOMATED_PILOT_STARTED', code='600519.SH',
                                  **pilot_window), ensure_ascii=False), flush=True)
            pilot = run(api, sftp, config.remote_root, pilot_plan, run_root, root,
                        data_dir=Path(connection['data_directory']).resolve(strict=True))
            save(run_root / 'pilot-summary.json', pilot)
            print(json.dumps(dict(event='AUTOMATED_PILOT_FINISHED', result=pilot), ensure_ascii=False), flush=True)
            if (pilot['status'] != 'RUN_CAPTURED_CHUNKS_ACKED_COVERAGE_NOT_VERIFIED'
                    or pilot['counts']['ACK_VERIFIED'] != 1
                    or sum(pilot['cache_cleanup_counts'][x] for x in ('CLEANED', 'NO_FILE')) != 1):
                raise ValueError('Automatic pilot needs review; full backfill not started')
            from historical.hikyuu.ingest.parallel_terminal_backfill import run_parallel
            result = run_parallel(plan, run_root, root, api)
            save(run_root / 'summary.json', result)
            publish_completion(sftp, config.remote_root, plan, result)
            print(json.dumps(dict(result, report=str(run_root / 'summary.json')), ensure_ascii=False), flush=True)
        except Exception as exc:
            message = _redact(type(exc).__name__ + ': ' + str(exc), config)
            print(json.dumps(dict(status='RUN_STOPPED_REQUIRES_REVIEW', error=message,
                                  report=str(run_root)), ensure_ascii=False), flush=True)
            raise SystemExit(1) from None
        finally:
            if sftp is not None:
                sftp.close()
            if ssh is not None:
                ssh.close()
            if api is not None:
                api.disconnect()
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


if __name__ == '__main__':
    main()
