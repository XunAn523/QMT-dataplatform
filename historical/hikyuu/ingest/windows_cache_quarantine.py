"""Reversibly rename one exact Windows cache file under an exclusive OS handle."""
import ctypes
from ctypes import wintypes
import hashlib
import os
from pathlib import Path
import stat
import uuid


class CacheMissingBeforeMove(FileNotFoundError):
    """The cache disappeared before any rename was attempted."""


def check_path(path):
    for entry in (path, *path.parents):
        info = entry.lstat()
        if stat.S_ISLNK(info.st_mode) or getattr(info, 'st_file_attributes', 0) & 0x400:
            raise ValueError('Reparse point refused')


def quarantine(path, destination_directory, expected, *, destination_name=None):
    if os.name != 'nt':
        raise RuntimeError('Windows required')
    path = Path(path).absolute()
    destination_directory = Path(destination_directory).absolute()
    try:
        check_path(path)
    except FileNotFoundError as exc:
        raise CacheMissingBeforeMove('Cache path unavailable before rename: ' + str(path)) from exc
    check_path(destination_directory)
    if not path.is_file() and not path.exists():
        raise CacheMissingBeforeMove('Cache file unavailable before rename: ' + str(path))
    if (not path.is_file() or not destination_directory.is_dir()
            or os.path.splitdrive(str(path))[0].casefold() != os.path.splitdrive(str(destination_directory))[0].casefold()):
        raise ValueError('Expected same-volume regular cache file and quarantine directory')
    try:
        info = path.stat()
    except FileNotFoundError as exc:
        raise CacheMissingBeforeMove('Cache file disappeared before rename: ' + str(path)) from exc
    if (info.st_size != expected['bytes'] or info.st_mtime_ns != expected['mtime_ns']):
        raise ValueError('Cache metadata changed after server confirmation')
    name = destination_name or (path.name + '.' + uuid.uuid4().hex + '.quarantine')
    if not name or Path(name).name != name:
        raise ValueError('Invalid quarantine destination name')
    dest = destination_directory / name
    if dest.exists() or dest.is_symlink():
        raise ValueError('Quarantine destination already exists')
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                                  wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    kernel.CreateFileW.restype = wintypes.HANDLE
    kernel.ReadFile.argtypes = [wintypes.HANDLE, wintypes.LPVOID, wintypes.DWORD,
                                ctypes.POINTER(wintypes.DWORD), wintypes.LPVOID]
    kernel.ReadFile.restype = wintypes.BOOL
    kernel.SetFileInformationByHandle.argtypes = [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD]
    kernel.SetFileInformationByHandle.restype = wintypes.BOOL
    kernel.GetFinalPathNameByHandleW.argtypes = [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD]
    kernel.GetFinalPathNameByHandleW.restype = wintypes.DWORD
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    # No sharing: the rename and all hash reads use the same exclusive handle.
    handle = kernel.CreateFileW(str(path), 0x80000000 | 0x00010000, 0, None, 3, 0x00200000, None)
    if handle == wintypes.HANDLE(-1).value:
        error = ctypes.get_last_error()
        if error in (2, 3):
            raise CacheMissingBeforeMove('Cache file unavailable before exclusive open: ' + str(path))
        raise ctypes.WinError(error)
    try:
        buf = ctypes.create_unicode_buffer(32768)
        length = kernel.GetFinalPathNameByHandleW(handle, buf, len(buf), 0)
        if not length or length >= len(buf):
            raise ctypes.WinError(ctypes.get_last_error())
        actual = buf.value
        if actual.startswith('\\\\?\\'):
            actual = actual[4:]
        if os.path.normcase(os.path.normpath(actual)) != os.path.normcase(os.path.normpath(str(path))):
            raise ValueError('Opened cache path differs from expected path')
        block = ctypes.create_string_buffer(1024 * 1024)
        count = wintypes.DWORD()
        h = hashlib.sha256()
        size = 0
        while True:
            if not kernel.ReadFile(handle, block, len(block), ctypes.byref(count), None):
                raise ctypes.WinError(ctypes.get_last_error())
            if not count.value:
                break
            size += count.value
            h.update(block.raw[:count.value])
        if size != expected['bytes'] or h.hexdigest() != expected['sha256']:
            raise ValueError('Cache content changed after server confirmation')
        dest_text = str(dest)
        units = len(dest_text.encode('utf-16-le')) // 2
        class RenameInfo(ctypes.Structure):
            _fields_ = [('replace', wintypes.BOOLEAN), ('root', wintypes.HANDLE),
                        ('name_bytes', wintypes.DWORD), ('name', wintypes.WCHAR * (units + 1))]
        data = RenameInfo()
        data.replace = 0
        data.root = None
        data.name_bytes = len(dest_text.encode('utf-16-le'))
        data.name = dest_text
        if not kernel.SetFileInformationByHandle(handle, 3, ctypes.byref(data),
                                                  RenameInfo.name.offset + data.name_bytes):
            raise ctypes.WinError(ctypes.get_last_error())
    finally:
        kernel.CloseHandle(handle)
    return dict(original=str(path), quarantine=str(dest), bytes=size, sha256=h.hexdigest(),
                deleted=False)


def delete_verified_quarantine(path, expected):
    """Delete a quarantined file only while its expected bytes are exclusively held."""
    if os.name != 'nt':
        raise RuntimeError('Windows required')
    path = Path(path).absolute()
    check_path(path)
    info = path.stat()
    if not stat.S_ISREG(info.st_mode) or info.st_size != expected['bytes'] or info.st_mtime_ns != expected['mtime_ns']:
        raise ValueError('Quarantine metadata changed')
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                                  wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    kernel.CreateFileW.restype = wintypes.HANDLE
    kernel.ReadFile.argtypes = [wintypes.HANDLE, wintypes.LPVOID, wintypes.DWORD,
                                ctypes.POINTER(wintypes.DWORD), wintypes.LPVOID]
    kernel.ReadFile.restype = wintypes.BOOL
    kernel.SetFileInformationByHandle.argtypes = [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD]
    kernel.SetFileInformationByHandle.restype = wintypes.BOOL
    kernel.GetFinalPathNameByHandleW.argtypes = [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD]
    kernel.GetFinalPathNameByHandleW.restype = wintypes.DWORD
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = kernel.CreateFileW(str(path), 0x80000000 | 0x00010000, 0, None, 3, 0x00200000, None)
    if handle == wintypes.HANDLE(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        name = ctypes.create_unicode_buffer(32768)
        count = kernel.GetFinalPathNameByHandleW(handle, name, len(name), 0)
        if not count or count >= len(name):
            raise ctypes.WinError(ctypes.get_last_error())
        actual = name.value[4:] if name.value.startswith('\\\\?\\') else name.value
        if os.path.normcase(os.path.normpath(actual)) != os.path.normcase(os.path.normpath(str(path))):
            raise ValueError('Opened quarantine path differs')
        block = ctypes.create_string_buffer(1024 * 1024)
        read = wintypes.DWORD()
        h = hashlib.sha256()
        size = 0
        while True:
            if not kernel.ReadFile(handle, block, len(block), ctypes.byref(read), None):
                raise ctypes.WinError(ctypes.get_last_error())
            if not read.value:
                break
            size += read.value
            h.update(block.raw[:read.value])
        if size != expected['bytes'] or h.hexdigest() != expected['sha256']:
            raise ValueError('Quarantine content changed')
        flag = wintypes.BOOLEAN(1)
        if not kernel.SetFileInformationByHandle(handle, 4, ctypes.byref(flag), ctypes.sizeof(flag)):
            raise ctypes.WinError(ctypes.get_last_error())
    finally:
        kernel.CloseHandle(handle)
    if path.exists():
        raise ValueError('Quarantine file still exists after delete')
    return dict(deleted=True, bytes=size, sha256=h.hexdigest())
