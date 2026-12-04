"""Bounded, independently retained local spool for planned L1 WAL losses.

The spool never deletes incidents and is not the ClickHouse exception table.
The caller must use an OS-backed local fence and provision a private directory.
An incident marked PLANNED is not proof its associated eviction committed.
"""
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import stat
import time

from realtime.intraday_quote_bars.l1_minute_wal import WalLoss, _sync_directory
from realtime.intraday_quote_bars.l1_storage_contract import LossSpoolError, LossIncident


class L1LossSpool:
    """Compatibility name; production owners must use the async storage port."""
    def __new__(cls,*args,**kwargs):
        from realtime.async_storage.legacy_boundary import legacy
        return legacy('L1LossSpool',*args,**kwargs)
