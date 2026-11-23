"""Discover closed-period archives without trusting unvalidated payloads."""
import hashlib
import json
from pathlib import Path
import re
import zipfile

from historical.hikyuu.ingest.daily_packed_delivery import LIMIT


class ClosedInbox:
    def __init__(self, plan, emit):
        self.allowed = {row['symbol'] for row in plan['securities']}
        self.emit = emit
        self.cache = {}

    def pending(self, incoming, seen):
        result = []
        for path in sorted(Path(incoming).glob('packed_*.zip')):
            match = re.fullmatch(r'packed_([0-9a-f]{64})\.zip', path.name)
            if not match or path.name in seen:
                continue
            digest = match.group(1)
            if path.name not in self.cache:
                try:
                    if path.is_symlink() or not path.is_file() or path.stat().st_size > LIMIT:
                        raise ValueError('Invalid closed archive')
                    with zipfile.ZipFile(path) as archive:
                        info = archive.getinfo('bundle.json')
                        if info.file_size > 65536: raise ValueError('Closed manifest too large')
                        payload = archive.read(info)
                    if hashlib.sha256(payload).hexdigest() != digest:
                        raise ValueError('Closed manifest digest differs')
                    manifest = json.loads(payload)
                    code = manifest.get('code')
                    if manifest.get('schema') != 'terminal-recent-closed-bundle-v1' or code not in self.allowed:
                        raise ValueError('Closed source outside plan')
                    self.cache[path.name] = dict(code=code, bundle_sha256=digest, packed=path)
                except Exception as exc:
                    self.cache[path.name] = None
                    self.emit(dict(event='CLOSED_ARCHIVE_REQUIRES_REVIEW', file=path.name,
                                   error_type=type(exc).__name__, production_writes=False))
            if self.cache[path.name] is not None:
                result.append(self.cache[path.name])
        return result
