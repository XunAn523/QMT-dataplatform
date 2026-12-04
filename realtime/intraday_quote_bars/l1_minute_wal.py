"""Dedicated, bounded two-minute L1 SQLite spool candidate.

Only call from an isolated persistence worker, never an SDK callback. The
caller must hold an OS-backed fence and provide a genuinely durable loss sink.
The marker, database and lock authority must be in dedicated private paths.
No ClickHouse write or day-end deletion is performed by this module.
"""
from contextlib import contextmanager
from itertools import islice
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import stat
import re
import time

from realtime.intraday_quote_bars.l1_input_stage import decode_buffered_l1
from realtime.intraday_quote_bars.two_minute_buffer import L1Fact, _fact_minute
from realtime.intraday_quote_bars.l1_storage_contract import MinuteWalError, MinuteWalBatchError, WalLoss


def _sync_directory(root: Path) -> None:
    if os.name == 'posix':
        descriptor = os.open(root, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


class L1MinuteWal:
    """Compatibility name; production owners must use the async storage port."""
    def __new__(cls,*args,**kwargs):
        from realtime.async_storage.legacy_boundary import legacy
        return legacy('L1MinuteWal',*args,**kwargs)
