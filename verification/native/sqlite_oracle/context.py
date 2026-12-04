"""Opt in explicitly in an isolated verification call, never by environment."""
from contextlib import contextmanager
from realtime.async_storage.legacy_boundary import verification_factories


@contextmanager
def enabled():
    from .infra import SessionState
    from .l1_minute_wal import L1MinuteWal
    from .l1_loss_spool import L1LossSpool
    from .storage import ExceptionLog
    from .local import LocalArchive
    from .writer import AsyncJournal
    from .cleanup import clean_session,clean_owned_wals
    token=verification_factories.set(dict(SessionState=SessionState,L1MinuteWal=L1MinuteWal,
        L1LossSpool=L1LossSpool,ExceptionLog=ExceptionLog,LocalArchive=LocalArchive,AsyncJournal=AsyncJournal,
        clean_session=clean_session,clean_owned_wals=clean_owned_wals))
    try:yield
    finally:verification_factories.reset(token)
