"""ctypes binding for the Rust ring required by the production QMT callback."""

from __future__ import annotations

import ctypes
import os
import queue
import time
from pathlib import Path
from typing import Generic, TypeVar


T = TypeVar("T")


class NativeIngressError(RuntimeError):
    pass


class _Descriptor(ctypes.Structure):
    _fields_ = [
        ("lane", ctypes.c_uint8),
        ("generation", ctypes.c_uint64),
        ("callback_seq", ctypes.c_uint64),
        ("lane_seq", ctypes.c_uint64),
        ("record_index", ctypes.c_uint32),
        ("payload_page", ctypes.c_uint32),
        ("payload_len", ctypes.c_uint32),
        ("t0_mono_ns", ctypes.c_uint64),
    ]


def _library() -> ctypes.PyDLL:
    value = os.environ.get("DATA_PLATFORM_QMT_NATIVE_INGRESS_LIBRARY", "").strip()
    if not value:
        raise NativeIngressError("DATA_PLATFORM_QMT_NATIVE_INGRESS_LIBRARY is required")
    path = Path(value)
    if not path.is_absolute() or not path.is_file():
        raise NativeIngressError("native ingress library must be an existing absolute file")
    library = ctypes.PyDLL(str(path))
    library.data_platform_ingress_ring_new.argtypes = [ctypes.c_size_t]
    library.data_platform_ingress_ring_new.restype = ctypes.c_void_p
    library.data_platform_ingress_ring_free.argtypes = [ctypes.c_void_p]
    library.data_platform_ingress_ring_can_publish.argtypes = [ctypes.c_void_p]
    library.data_platform_ingress_ring_can_publish.restype = ctypes.c_bool
    library.data_platform_ingress_ring_try_publish.argtypes = [ctypes.c_void_p, _Descriptor]
    library.data_platform_ingress_ring_try_publish.restype = ctypes.c_int
    library.data_platform_ingress_ring_try_consume.argtypes = [ctypes.c_void_p, ctypes.POINTER(_Descriptor)]
    library.data_platform_ingress_ring_try_consume.restype = ctypes.c_int
    return library


class NativeObjectRing(Generic[T]):
    """Preallocated Python slots whose ownership is sequenced by the Rust SPSC ring.

    ``PyDLL`` intentionally retains the GIL during each native call. QMT may invoke
    callbacks on multiple vendor threads; the GIL serializes those producers into
    the ring's declared single-producer contract without a waiting Python lock.
    """

    def __init__(self, capacity: int) -> None:
        self._closed = True
        self._ring: int | None = None
        if capacity <= 0 or not capacity & (capacity - 1) == 0:
            raise NativeIngressError("native ingress capacity must be a power of two")
        self._library = _library()
        self._ring = self._library.data_platform_ingress_ring_new(capacity)
        if not self._ring:
            raise NativeIngressError("native ingress ring allocation failed")
        self.maxsize = capacity
        self._mask = capacity - 1
        self._slots: list[T | None] = [None] * capacity
        self._write_ticket = 0
        self._closed = False

    def put_nowait(self, value: T) -> None:
        if self._closed or not self._library.data_platform_ingress_ring_can_publish(self._ring):
            raise queue.Full
        index = self._write_ticket & self._mask
        self._slots[index] = value
        descriptor = _Descriptor(payload_page=index, callback_seq=self._write_ticket + 1)
        outcome = self._library.data_platform_ingress_ring_try_publish(self._ring, descriptor)
        if outcome != 1:
            self._slots[index] = None
            if outcome == 0:
                raise queue.Full
            raise NativeIngressError("native ingress publish failed")
        self._write_ticket += 1

    def get_nowait(self) -> T:
        descriptor = _Descriptor()
        outcome = self._library.data_platform_ingress_ring_try_consume(self._ring, ctypes.byref(descriptor))
        if outcome == 0:
            raise queue.Empty
        if outcome != 1:
            raise NativeIngressError("native ingress consume failed")
        index = int(descriptor.payload_page)
        value = self._slots[index]
        self._slots[index] = None
        if value is None:
            raise NativeIngressError("native ingress referenced an empty Python slot")
        return value

    def get(self, *, timeout: float) -> T:
        deadline = time.monotonic() + timeout
        while True:
            try:
                return self.get_nowait()
            except queue.Empty:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(min(0.0005, max(0.0, deadline - time.monotonic())))

    def qsize(self) -> int:
        return sum(item is not None for item in self._slots)

    def empty(self) -> bool:
        return self.qsize() == 0

    def task_done(self) -> None:
        return

    def close(self) -> None:
        if not self._closed and self._ring is not None:
            self._closed = True
            self._library.data_platform_ingress_ring_free(self._ring)
            self._ring = None

    def __del__(self) -> None:
        try:
            self.close()
        except (AttributeError, OSError):
            pass


__all__ = ["NativeIngressError", "NativeObjectRing"]
