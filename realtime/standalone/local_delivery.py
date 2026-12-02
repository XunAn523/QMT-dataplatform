"""Windows atomic source availability shared with native producer and consumers."""
import ctypes
import os


class SourceGate:
    def __init__(self, library, name):
        if os.name != "nt":
            raise ValueError("local delivery requires Windows x64")
        self.library = ctypes.CDLL(str(library))
        self.library.qmt_gate_build.argtypes = []
        self.library.qmt_gate_build.restype = ctypes.c_char_p
        self.library.qmt_gate_create.argtypes = [ctypes.c_char_p]
        self.library.qmt_gate_create.restype = ctypes.c_void_p
        self.library.qmt_gate_ready.argtypes = [ctypes.c_void_p]
        self.library.qmt_gate_ready.restype = ctypes.c_int
        self.library.qmt_gate_revoke.argtypes = [ctypes.c_void_p]
        self.library.qmt_gate_revoke.restype = None
        self.library.qmt_gate_state.argtypes = [ctypes.c_void_p]
        self.library.qmt_gate_state.restype = ctypes.c_uint
        self.library.qmt_gate_close.argtypes = [ctypes.c_void_p]
        self.library.qmt_gate_close.restype = None
        self.build = self.library.qmt_gate_build().decode("ascii")
        self.handle = self.library.qmt_gate_create(name.encode("ascii"))
        if not self.handle:
            raise RuntimeError("source gate creation failed; use a fresh channel name")
        self.name = name

    def ready(self):
        if not self.handle or self.library.qmt_gate_ready(self.handle):
            raise RuntimeError("revoked local delivery requires a fresh source gate")

    def revoke(self):
        if self.handle:
            self.library.qmt_gate_revoke(self.handle)

    def state(self):
        return self.library.qmt_gate_state(self.handle)

    def close(self):
        if self.handle:
            self.revoke()
            self.library.qmt_gate_close(self.handle)
            self.handle = None
