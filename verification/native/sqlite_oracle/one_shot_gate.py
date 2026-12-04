"""Durable reservation for at-most-once L1 Bar publication decisions.

Run only in a dedicated off-source worker against one explicitly initialized,
local SQLite database shared by contenders. This does not publish a message,
guarantee consumer delivery, or provide a distributed/network-filesystem fence.
"""

import os
import sqlite3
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
    """Reserve a unique per-day key before sending, never after sending."""

    def __init__(self, path: Path, *, trading_date: str, max_entries: int):
        _check_config(trading_date, max_entries)
        self._path = Path(path).resolve()
        self._date = trading_date
        self._max_entries = max_entries
        connection = self._connect()
        try:
            rows = connection.execute('SELECT trading_date, max_entries FROM gate_config').fetchall()
            if rows != [(trading_date, max_entries)]:
                raise GateError('gate configuration mismatch')
        except sqlite3.Error as exc:
            raise GateError('gate configuration cannot be read') from exc
        finally:
            connection.close()

    @classmethod
    def initialize(cls, path: Path, *, trading_date: str, max_entries: int) -> 'OneShotGate':
        """Create a new exclusive day gate; never use to recover a missing gate."""
        _check_config(trading_date, max_entries)
        target = Path(path).resolve()
        try:
            descriptor = os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(descriptor)
        except OSError as exc:
            raise GateError('new gate database could not be created exclusively') from exc
        connection = None
        try:
            connection = sqlite3.connect(str(target), timeout=0, isolation_level=None)
            if connection.execute('PRAGMA journal_mode=WAL').fetchone()[0].lower() != 'wal':
                raise GateError('gate requires SQLite WAL mode')
            connection.execute('PRAGMA synchronous=FULL')
            connection.execute('BEGIN IMMEDIATE')
            connection.execute('CREATE TABLE gate_config (trading_date TEXT NOT NULL, max_entries INTEGER NOT NULL)')
            connection.execute('INSERT INTO gate_config VALUES (?, ?)', (trading_date, max_entries))
            connection.execute('CREATE TABLE decisions (symbol TEXT NOT NULL, period TEXT NOT NULL, label_ns INTEGER NOT NULL, PRIMARY KEY (symbol, period, label_ns)) WITHOUT ROWID')
            connection.execute('COMMIT')
        except sqlite3.Error as exc:
            raise GateError('new gate database initialization failed') from exc
        finally:
            if connection is not None:
                connection.close()
        return cls(target, trading_date=trading_date, max_entries=max_entries)

    def _connect(self) -> sqlite3.Connection:
        connection = None
        try:
            connection = sqlite3.connect(self._path.as_uri() + '?mode=rw', uri=True, timeout=0, isolation_level=None)
            connection.execute('PRAGMA synchronous=FULL')
            return connection
        except sqlite3.Error as exc:
            if connection is not None:
                connection.close()
            raise GateError('gate database unavailable') from exc

    def reserve(self, *, trading_date: str, symbol: str, period: str, label_ns: int) -> bool:
        if trading_date != self._date:
            raise GateError('reservation trading date does not match gate')
        if not isinstance(symbol, str) or not symbol or len(symbol) > 32 or symbol != symbol.strip():
            raise GateError('invalid symbol')
        if not isinstance(period, str) or period not in {'1m', '5m', '15m', '30m', '60m'}:
            raise GateError('invalid period')
        if isinstance(label_ns, bool) or not isinstance(label_ns, int) or not 0 < label_ns < 2**63 or label_ns % 60_000_000_000:
            raise GateError('invalid label')
        try:
            local_date = datetime.fromtimestamp(label_ns // 1_000_000_000, tz=ZoneInfo('Asia/Shanghai')).date().isoformat()
        except (ValueError, OSError, OverflowError) as exc:
            raise GateError('invalid label time') from exc
        if local_date != self._date:
            raise GateError('label date does not match gate')
        connection = self._connect()
        try:
            connection.execute('BEGIN IMMEDIATE')
            key = (symbol, period, label_ns)
            if connection.execute('SELECT 1 FROM decisions WHERE symbol=? AND period=? AND label_ns=?', key).fetchone():
                connection.execute('COMMIT')
                return False
            if connection.execute('SELECT COUNT(*) FROM decisions').fetchone()[0] >= self._max_entries:
                raise GateError('gate capacity exceeded')
            connection.execute('INSERT INTO decisions VALUES (?, ?, ?)', key)
            connection.execute('COMMIT')
            return True
        except sqlite3.Error as exc:
            raise GateError('gate reservation unavailable') from exc
        finally:
            if connection.in_transaction:
                connection.execute('ROLLBACK')
            connection.close()
