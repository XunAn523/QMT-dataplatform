"""L2 audit compatibility API, exclusively owned by the auxiliary I/O worker."""
from realtime.async_storage.audit_thread import ThreadAuditLog


class SegmentedL2Log(ThreadAuditLog):
    def __init__(self,owner,*,segment_bytes=64*1024*1024,max_total_bytes=1024*1024*1024,
                 max_segments=16,min_free_bytes=5*1024**3):
        owner.guard()
        # Native bounded Journal owns physical segments. Logical retention
        # never evicts an unreviewed incident to make room.
        super().__init__(owner,max_bytes=min(max_total_bytes,64*1024*1024))
