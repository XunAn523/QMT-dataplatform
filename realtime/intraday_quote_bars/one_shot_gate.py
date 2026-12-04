"""Durable reservation for at-most-once L1 Bar publication decisions.

Run only in a dedicated off-source worker against one explicitly initialized,
local SQLite database shared by contenders. This does not publish a message,
guarantee consumer delivery, or provide a distributed/network-filesystem fence.
"""

import os
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo


class GateError(RuntimeError):
    """Reservation could not be proved; caller must not publish."""


def _check_config(trading_date: str, max_entries: int) -> None:
    try:
        valid_date = date.fromisoformat(trading_date).isoformat() == trading_date
    except (TypeError, ValueError):
        valid_date = False
    if not valid_date or isinstance(max_entries, bool) or not isinstance(max_entries, int) or not 0 < max_entries < 2**63:
        raise GateError('gate configuration is invalid')


class OneShotGate:
    @classmethod
    async def open(cls,*args,**kwargs):
        from realtime.async_storage.gate import AsyncOneShotGate
        return await AsyncOneShotGate.open(*args,**kwargs)
    def __new__(cls,*args,**kwargs):
        from realtime.async_storage.legacy_boundary import legacy
        return legacy('OneShotGate',*args,**kwargs)
