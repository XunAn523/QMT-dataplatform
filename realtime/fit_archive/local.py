"""Durable journal groups and the standalone SQLite/Parquet manifest."""

import ctypes
import json
import os
import shutil
from contextlib import closing, contextmanager
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from .records import (MAX_BYTES, MAX_ROWS, ArchiveError, IntegrityError, batch_identity,
                      canonical, decode, encode, sha)

PARQUET_SCHEMA = pa.schema([
    ("seq", pa.int64()), ("end", pa.int64()), ("record_id", pa.string()),
    ("content_sha256", pa.string()), ("payload", pa.binary()),
], metadata={b"qmt_schema": b"l2_fit_archive.v1"})
MAX_PACK_BYTES = 64 * 1024 * 1024
MAX_PACK_GROUPS = 64

SCHEMA = """
CREATE TABLE IF NOT EXISTS streams (
    run TEXT NOT NULL, shard TEXT NOT NULL, meta TEXT NOT NULL,
    durable INTEGER NOT NULL DEFAULT 0, sealed INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(run, shard)
);
CREATE TABLE IF NOT EXISTS batches (
    id TEXT PRIMARY KEY, run TEXT NOT NULL, shard TEXT NOT NULL, first INTEGER NOT NULL,
    last INTEGER NOT NULL, rows INTEGER NOT NULL, frame_bytes INTEGER NOT NULL,
    digest TEXT NOT NULL, gaps TEXT NOT NULL,
    journal INTEGER NOT NULL DEFAULT 1, parquet_sha TEXT, parquet_path TEXT, parquet_group INTEGER,
    expired INTEGER NOT NULL DEFAULT 0,
    error TEXT, created INTEGER NOT NULL DEFAULT (unixepoch()),
    UNIQUE(run, shard, first), FOREIGN KEY(run, shard) REFERENCES streams(run, shard)
);
CREATE TABLE IF NOT EXISTS generations (
    name TEXT PRIMARY KEY, active INTEGER NOT NULL CHECK(active IN (0,1))
);
CREATE UNIQUE INDEX IF NOT EXISTS active_generation ON generations(active) WHERE active=1;
CREATE TABLE IF NOT EXISTS imports (
    generation TEXT NOT NULL, batch TEXT NOT NULL, status TEXT NOT NULL,
    published INTEGER UNIQUE, error TEXT, PRIMARY KEY(generation, batch)
);
CREATE TABLE IF NOT EXISTS publication_clock (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), value INTEGER NOT NULL
);
INSERT OR IGNORE INTO publication_clock VALUES (1,0);
CREATE TABLE IF NOT EXISTS snapshots (
    token TEXT PRIMARY KEY, generation TEXT NOT NULL, publication INTEGER NOT NULL,
    filters TEXT NOT NULL, coverage TEXT NOT NULL, expires INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS retired_objects (path TEXT PRIMARY KEY);
"""



_WINDOWS_PATH = "\\\\?\\"
_WINDOWS_UNC = _WINDOWS_PATH + "UNC\\"


def _file_path(path, *, traverse=False):
    """Use explicit Win32 paths without changing the manifest's relative paths."""
    if os.name != "nt" or (not traverse and len(str(path)) < 248):
        return path
    value = os.path.abspath(path)
    if value.startswith(_WINDOWS_PATH):
        return Path(value)
    if value.startswith("\\\\"):
        return Path(_WINDOWS_UNC + value[2:])
    return Path(_WINDOWS_PATH + value)


def _without_windows_prefix(path):
    value = str(path)
    if os.name == "nt":
        if value.startswith(_WINDOWS_UNC):
            value = "\\\\" + value[len(_WINDOWS_UNC):]
        elif value.startswith(_WINDOWS_PATH):
            value = value[len(_WINDOWS_PATH):]
    return Path(value)


@contextmanager
def _read_parquet_file(path):
    # Pass an open stream so Arrow doesn't re-normalize the Win32 prefix.
    with _file_path(path).open("rb") as handle, pq.ParquetFile(handle) as parquet:
        yield parquet


def durable_move(source, target):
    """Publish completed files in the same directory."""
    if os.name == "nt":
        move = ctypes.WinDLL("kernel32", use_last_error=True).MoveFileExW
        move.argtypes = (ctypes.c_wchar_p, ctypes.c_wchar_p, ctypes.c_uint)
        move.restype = ctypes.c_int
        if not move(str(_file_path(source)), str(_file_path(target)), 0x8):  # MOVEFILE_WRITE_THROUGH
            raise ctypes.WinError(ctypes.get_last_error())
    else:
        os.rename(source, target)
        descriptor = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def file_sha(path):
    import hashlib
    with _file_path(path).open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def noop(_):
    pass


class LocalArchive:
    """Legacy constructor is verification-only; use async_storage.Archive."""
    def __new__(cls,*args,**kwargs):
        from realtime.async_storage.legacy_boundary import legacy
        return legacy('LocalArchive',*args,**kwargs)


def new_generation():
    return "qmt_l2_fit_" + uuid4().hex
