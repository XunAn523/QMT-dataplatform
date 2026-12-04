"""Old file reset APIs are disabled; native/PG owns generations and cleanup."""
from hashlib import sha256
from pathlib import Path


def path_guard(path):
    path=Path(path)
    if not path.is_absolute() or any(p.is_symlink() or getattr(p,'is_junction',lambda:False)() for p in (path,*path.parents)):
        raise ValueError('absolute non-reparse ownership path required')
    return path


def file_hash(path):
    value=sha256()
    with path_guard(path).open('rb') as stream:
        for block in iter(lambda:stream.read(1024*1024),b''):value.update(block)
    return value.hexdigest()


def plan_reset(*args,**kwargs):
    from realtime.async_storage.legacy_boundary import legacy
    return legacy('plan_reset',*args,**kwargs)


def reset_local_day(*args,**kwargs):
    from realtime.async_storage.legacy_boundary import legacy
    return legacy('reset_local_day',*args,**kwargs)
