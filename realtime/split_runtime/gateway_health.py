"""Preencoded, explicitly timestamped diagnostics; no JSON work on HTTP requests."""
from pathlib import Path
import time
from realtime.split_runtime.auxiliary_io import AuxiliaryOperation
from realtime.split_runtime.aux_snapshot import pack,unpack
from realtime.split_runtime.owner_latest_io import SnapshotLatestIO


class GatewayHealthCache:
    def __init__(self,root):
        self.root=Path(root);self.cached=None
        self.operation=AuxiliaryOperation('gateway-health',dict(root=str(self.root)))
        # Preserve legacy 128 KiB private snapshots, plus one in flight.
        # The rendered public health response is still capped at 64 KiB.
        self.io=SnapshotLatestIO(self._write,max_snapshot_bytes=128*1024,
            encoded_operation=True,finalizer=self.operation.close)

    def _write(self,key,body):
        result=self.operation(key,body)
        if result=='CONFIRMED':
            path=self.root/'status-health.json'
            if path.is_symlink() or path.stat().st_size>65536:return 'UNCERTAIN'
            self.cached=(path.read_bytes(),unpack(body)['observed_mono_ns'])
        return result

    def offer(self,value):
        self.io.results()
        accepted=self.io.offer_encoded('health',pack(value))
        # A fixed latest key coalesces refreshes while auxiliary work is busy.
        self.io.flush(limit=1)
        return accepted

    def response(self,*,now_ns=None):
        value=self.cached
        if value is None:return None
        body,sampled=value;age=(time.monotonic_ns() if now_ns is None else now_ns)-sampled
        return (body,age) if 0<=age<=5_000_000_000 else None

    def close(self):
        self.io.results();self.io.close()
