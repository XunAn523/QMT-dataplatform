"""Stage and deliver one immutable finished-period source bundle."""
from contextlib import AbstractContextManager
import json
import os
from pathlib import Path
import re
import tempfile

from historical.hikyuu.ingest.daily_market_bundle import sha
from historical.hikyuu.ingest.daily_packed_delivery import pack
from historical.hikyuu.ingest.recent_closed_bundle import decode
from historical.hikyuu.ingest.recent_closed_source import bundle_files, capture
from historical.hikyuu.ingest.run_terminal_holdings_backfill import load_state, save_state


def capture_and_deliver(api, code, plan, calendar, at, root, *, lock_factory, deliver, stage_only=False):
    if not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code):
        raise ValueError('Invalid source symbol')
    control = Path(root) / code.replace('.', '_')
    if control.is_symlink(): raise ValueError('Unexpected closed source control link')
    control.mkdir(parents=True, exist_ok=True)
    state_path = control / 'state.json'
    if state_path.exists():
        state = load_state(state_path)
        if (state.get('schema') != 'recent-closed-delivery-state-v1' or state.get('code') != code
                or state.get('status') not in ('STAGED', 'DELIVERED_NOT_PUBLISHED')
                or not re.fullmatch(r'[0-9a-f]{64}', str(state.get('bundle_sha256', '')))):
            raise ValueError('Closed source checkpoint requires review')
    else:
        lock = lock_factory(code)
        if not isinstance(lock, AbstractContextManager): raise ValueError('Shared symbol lock required')
        with lock:
            report, raw = capture(api, code, plan, calendar, at() if callable(at) else at)
        files = bundle_files(report, raw)
        digest = sha(files['bundle.json'])
        decode(pack(files), digest, plan, calendar)
        stage = Path(tempfile.mkdtemp(prefix='closed-source-', dir=control))
        for name, payload in files.items():
            with (stage / name).open('xb') as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
        state = dict(schema='recent-closed-delivery-state-v1', code=code, status='STAGED',
                     bundle_sha256=digest, stage_name=stage.name, database_written=False, cache_deleted=False)
        save_state(state_path, state)
    name = state.get('stage_name')
    if not isinstance(name, str) or not re.fullmatch(r'closed-source-[a-zA-Z0-9_-]+', name):
        raise ValueError('Invalid closed source stage')
    stage = control / name
    if stage.is_symlink() or not stage.is_dir(): raise ValueError('Unexpected closed source stage')
    manifest_path = stage / 'bundle.json'
    if manifest_path.is_symlink() or not manifest_path.is_file() or manifest_path.stat().st_size > 65536:
        raise ValueError('Invalid closed source bundle')
    manifest_bytes = manifest_path.read_bytes()
    manifest = json.loads(manifest_bytes)
    inventory = manifest.get('files')
    if not isinstance(inventory, dict) or len(inventory) > 6:
        raise ValueError('Invalid closed source inventory')
    files = {}
    for filename in inventory:
        if not re.fullmatch(r'[a-zA-Z0-9_-]+\.(csv|json)', filename):
            raise ValueError('Invalid closed source filename')
        path = stage / filename
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 20*1024*1024:
            raise ValueError('Unexpected closed source file')
        files[filename] = path.read_bytes()
    files['bundle.json'] = manifest_bytes
    decode(pack(files), state['bundle_sha256'], plan, calendar)
    if state['status'] == 'DELIVERED_NOT_PUBLISHED':
        return dict(state, replay=True)
    if stage_only:
        return dict(state, replay=False)
    returned = deliver(files)
    if returned != state['bundle_sha256']:
        raise ValueError('Closed source delivery digest differs')
    state = dict(state, status='DELIVERED_NOT_PUBLISHED')
    save_state(state_path, state)
    return dict(state, replay=False)


def deliver_staged(code, plan, calendar, root, deliver):
    def no_capture(_): raise RuntimeError('Upload requires an existing closed source stage')
    return capture_and_deliver(None, code, plan, calendar, None, root,
                               lock_factory=no_capture, deliver=deliver)
