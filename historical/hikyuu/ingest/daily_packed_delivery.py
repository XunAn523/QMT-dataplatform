"""Single-file daily transport; original bundle identities and receipts are unchanged.

Archives remain evidence. Only fully verified, locally durable directories become
visible to the existing publisher. No archive paths are extracted by ZipFile.
"""
import errno
import io
import json
import os
from pathlib import Path
import posixpath
import re
import stat
import tempfile
import uuid
import zipfile

from historical.hikyuu.ingest.daily_market_bundle import MAX_BYTES, load_bundle, sha

LIMIT = MAX_BYTES + 1024 * 1024


def pack(files):
    if not 2 <= len(files) <= 14 or 'bundle.json' not in files:
        raise ValueError('Invalid packed inventory')
    if sum(map(len, files.values())) > LIMIT:
        raise ValueError('Packed bundle too large')
    output = io.BytesIO()
    with zipfile.ZipFile(output, 'w', compression=zipfile.ZIP_DEFLATED, compresslevel=1) as archive:
        for name, data in sorted(files.items()):
            if not re.fullmatch(r'[a-zA-Z0-9_-]+\.(csv|json)', name):
                raise ValueError('Invalid packed filename')
            info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, data, compresslevel=1)
    return output.getvalue()


def deliver_packed(sftp, remote_root, files):
    if posixpath.basename(remote_root) != 'qmt_kline':
        raise ValueError('Unexpected SFTP root')
    digest = sha(files['bundle.json'])
    payload = pack(files)
    final = posixpath.join(posixpath.dirname(remote_root), 'hikyuu_terminal_samples',
                          'packed_' + digest + '.zip')
    def verify(path):
        with sftp.open(path, 'rb') as stream:
            data = stream.read(LIMIT + 1)
        if len(data) != len(payload) or sha(data) != sha(payload):
            raise ValueError('Remote packed bundle differs')
    try:
        attrs = sftp.lstat(final)
    except OSError as exc:
        if exc.errno != errno.ENOENT:
            raise
    else:
        if not stat.S_ISREG(attrs.st_mode):
            raise ValueError('Invalid remote packed file')
        verify(final)
        return digest
    temporary = final + '.partial-' + uuid.uuid4().hex
    # Partial uploads never match the receiver's discovery pattern.
    with sftp.open(temporary, 'wb') as stream:
        stream.write(payload)
    verify(temporary)
    # SFTP rename does not replace an existing target. An uncertain rename is
    # resolved by verifying the final file on retry, not by overwriting it.
    sftp.rename(temporary, final)
    return digest


def _sync_directory(path):
    if os.name == 'posix':
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def materialize(path, incoming, plan):
    path, incoming = Path(path), Path(incoming)
    match = re.fullmatch(r'packed_([0-9a-f]{64})\.zip', path.name)
    if (not match or path.parent != incoming or path.is_symlink()
            or not path.is_file() or path.stat().st_size > LIMIT):
        raise ValueError('Invalid packed delivery')
    digest = match.group(1)
    data = path.read_bytes()
    if len(data) > LIMIT:
        raise ValueError('Packed delivery too large')
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        infos = archive.infolist()
        names = [info.filename for info in infos]
        if (not 2 <= len(names) <= 14 or len(set(names)) != len(names)
                or 'bundle.json' not in names or sum(i.file_size for i in infos) > LIMIT):
            raise ValueError('Invalid packed inventory')
        for info in infos:
            mode = info.external_attr >> 16
            if (not re.fullmatch(r'[a-zA-Z0-9_-]+\.(csv|json)', info.filename)
                    or info.flag_bits & 1 or stat.S_ISLNK(mode)
                    or info.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)):
                raise ValueError('Unsafe packed member')
        files = {info.filename: archive.read(info) for info in infos}
    if sha(files['bundle.json']) != digest:
        raise ValueError('Packed manifest hash differs')
    manifest = json.loads(files['bundle.json'])
    if (manifest.get('trade_day') != plan['trade_day']
            or manifest.get('code') not in {r['symbol'] for r in plan['securities']}
            or set(files) != set(manifest.get('files', {})) | {'bundle.json'}):
        raise ValueError('Packed plan or inventory differs')
    final = incoming / ('sample_' + digest[:24])
    if final.exists() or final.is_symlink():
        load_bundle(final, digest)
        if any((final / name).read_bytes() != value for name, value in files.items()):
            raise ValueError('Existing daily bundle differs')
        return final
    stage = Path(tempfile.mkdtemp(prefix='.unpack-', dir=incoming))
    # On failure retain staging evidence, never publish an incomplete directory.
    for name, value in files.items():
        with (stage / name).open('xb') as stream:
            stream.write(value)
            stream.flush()
            os.fsync(stream.fileno())
        (stage / name).chmod(0o644)
    load_bundle(stage, digest)
    stage.chmod(0o755)
    _sync_directory(stage)
    os.rename(stage, final)
    _sync_directory(incoming)
    return final


def discover_packed(incoming, plan, inspected, emit):
    """Called under the existing singleton receiver lock; bounded per scan."""
    count = 0
    for path in sorted(incoming.glob('packed_*.zip')):
        if path.name in inspected:
            continue
        try:
            materialize(path, incoming, plan)
        except Exception as exc:
            # Preserve bad sources and expose a review event; never insert them.
            emit(dict(event='DAILY_PACKED_REQUIRES_REVIEW', file=path.name,
                      error_type=type(exc).__name__, production_writes=False))
        inspected.add(path.name)
        count += 1
        if count >= 32:
            break


class PackedInbox:
    """Route by a bounded manifest read; full validation/expansion runs in workers."""
    def __init__(self, plan, emit):
        self.plan,self.emit=plan,emit
        self.universe={row['symbol'] for row in plan['securities']}
        self.cache={}

    def pending(self,incoming,seen):
        result=[]
        for path in sorted(incoming.glob('packed_*.zip')):
            match=re.fullmatch(r'packed_([0-9a-f]{64})\.zip',path.name)
            if not match: continue
            digest=match.group(1)
            folder=incoming/('sample_'+digest[:24])
            if folder.name in seen: continue
            if path.name not in self.cache:
                try:
                    if path.is_symlink() or not path.is_file() or path.stat().st_size>LIMIT:
                        raise ValueError('Invalid packed file')
                    with zipfile.ZipFile(path) as archive:
                        infos=archive.infolist()
                        if not 2<=len(infos)<=14 or len({i.filename for i in infos})!=len(infos):
                            raise ValueError('Invalid packed inventory')
                        info=archive.getinfo('bundle.json')
                        if info.file_size>65536: raise ValueError('Manifest too large')
                        payload=archive.read(info)
                    if sha(payload)!=digest: raise ValueError('Manifest hash mismatch')
                    meta=json.loads(payload)
                    code=meta.get('code')
                    if (meta.get('schema')!='terminal-daily-market-bundle-v1' or code not in self.universe
                            or meta.get('trade_day')!=self.plan['trade_day']):
                        raise ValueError('Packed plan mismatch')
                    self.cache[path.name]=dict(code=code,folder=folder,bundle_sha256=digest,packed=path)
                except Exception as exc:
                    self.cache[path.name]=None
                    self.emit(dict(event='DAILY_PACKED_REQUIRES_REVIEW',file=path.name,
                                   error_type=type(exc).__name__,production_writes=False))
            item=self.cache[path.name]
            if item is not None: result.append(item)
        return result
