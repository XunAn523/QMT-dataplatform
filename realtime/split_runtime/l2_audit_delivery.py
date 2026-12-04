"""L2 exact-version delivery through the asynchronous native/PG audit port."""
from realtime.async_storage.audit_thread import ThreadDeliveryJournal
from realtime.split_runtime.reliable_exception_io import ReliableExceptionIO

L2DeliveryJournal=ThreadDeliveryJournal


class ReliableL2AuditIO(ReliableExceptionIO):
    def __init__(self,operation,*,owner,**options):
        super().__init__(operation,owner=owner,journal_factory=L2DeliveryJournal,decode_body=lambda body:body,
            retain_rejection_refs=True,rotate_rejection_segments=True,**options)
