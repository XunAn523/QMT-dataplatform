"""Explicit verification-only injection; no production database fallback."""
from contextvars import ContextVar

verification_factories=ContextVar('qmt_verification_oracles',default={})


class RetiredStorage(RuntimeError):
    pass


def legacy(name,*args,**kwargs):
    factory=verification_factories.get().get(name)
    if factory is None:
        raise RetiredStorage(name+' requires migration to the asynchronous storage port; legacy persistence is disabled')
    return factory(*args,**kwargs)


def require_native_runtime_root(root):
    """Management-only guard: enabling PG must not silently ignore old decisions."""
    from pathlib import Path
    root=Path(root)
    patterns=('????-??-??/*.sqlite3*','????-??-??/l1-minute-wal-*/l1-minute.sqlite3*',
              'l1-exception-spool-*/l1-exceptions.sqlite3*','l1-*.sqlite3*','l2-*.sqlite3*','gateway*.sqlite3*')
    split=root/'realtime-split'
    if any(next(split.glob(pattern),None) is not None for pattern in patterns) or any((root/'l2-archive').glob('manifest.sqlite3*')):
        raise RetiredStorage('legacy persistence remains in this runtime root; migrate into a fresh native/PG runtime root before starting')
