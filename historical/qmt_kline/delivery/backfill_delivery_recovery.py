"""Recover only owned, unpublished BACKFILL staging directories."""
import os
import re
import uuid
from pathlib import Path

from ..contracts.common import read_json
from .delivery_v2 import validate_delivery_v3


def recover_staging(output_root, run_id, source_sha, backend=None):
    if not re.fullmatch(r'backfill_[0-9]{8}_[a-f0-9]{16}', run_id):
        raise ValueError('unsafe staging run id')
    root = Path(output_root).resolve()
    staging, ready = root/'staging'/run_id, root/'ready'/run_id
    if not staging.exists():
        return None
    if staging.is_symlink() or staging.resolve() != staging or not staging.is_dir():
        raise ValueError('unsafe backfill staging path')
    if (staging/'manifest.sha256').exists():
        validate_delivery_v3(staging, backend=backend, expected_task_kind='BACKFILL')
        manifest = read_json(staging/'manifest.json')
        if manifest['run_id'] != run_id or manifest['source_manifest_sha256'] != source_sha:
            raise ValueError('staging identity changed')
        ready.parent.mkdir(parents=True, exist_ok=True)
        if ready.parent.resolve() != ready.parent or ready.exists():
            raise ValueError('unsafe staging destination')
        os.rename(staging, ready)
        return ready
    # Both exact paths are beneath the verified staging parent. Preserve payloads
    # for diagnosis and disk accounting; no recursive deletion or broad cleanup.
    archived = staging.with_name(run_id+'.abandoned.'+uuid.uuid4().hex)
    os.rename(staging, archived)
    return None
