"""L2 immutable encoded delivery journal, separate from legacy/full audit files."""
import json,sqlite3,time,os
from realtime.split_runtime.infra import encode
from realtime.split_runtime.reliable_exception_io import DeliveryJournal,ReliableExceptionIO


class L2DeliveryJournal(DeliveryJournal):
    def __init__(self,owner,max_items,max_bytes):
        owner.guard();self.owner=owner
        self.path=owner.root/'l2-audit-delivery.sqlite3'
        if self.path.is_symlink():raise ValueError('L2 delivery journal symlink')
        self.db=sqlite3.connect(self.path,isolation_level=None)
        self.db.execute('PRAGMA journal_mode=DELETE');self.db.execute('PRAGMA synchronous=FULL')
        pages=(32*1024*1024)//self.db.execute('PRAGMA page_size').fetchone()[0]
        if self.db.execute(f'PRAGMA max_page_count={pages}').fetchone()[0]>pages:
            self.db.close();raise RuntimeError('L2 delivery journal capacity exceeded')
        self.max_items,self.max_bytes=max_items,max_bytes
        self.db.executescript('''CREATE TABLE IF NOT EXISTS delivery_tasks(
          k TEXT,h TEXT,v BLOB,at_ns INTEGER,PRIMARY KEY(k,h));
          CREATE TABLE IF NOT EXISTS delivery_meta(k TEXT PRIMARY KEY,v BLOB);''')
        for previous in (owner.root/'l2-audit-prior-generation.json',owner.root/'status-l2.json'):
            if previous.is_file() and not previous.is_symlink() and previous.stat().st_size<=128*1024:
                value=json.loads(previous.read_bytes())
                if value.get('evidence_failed') is True and value.get('pid')!=os.getpid():
                    self.db.execute("INSERT OR REPLACE INTO delivery_meta VALUES('previous_failed_generation',?)",(encode(
                        {k:value.get(k) for k in ('pid','release','sampled_at_utc_ns','evidence_failed')}),))

    def failure(self,key,body,error,attempt,result,provenance):
        row=dict(provenance,attempt=attempt,result=result,sqlite_errorcode=getattr(error,'sqlite_errorcode',None),
            error_code=getattr(error,'error_code',None),at_utc_ns=time.time_ns())
        previous=self.db.execute("SELECT v FROM delivery_meta WHERE k='recent_failures'").fetchone()
        recent=json.loads(previous[0]) if previous else []
        self.db.execute("INSERT OR REPLACE INTO delivery_meta VALUES('recent_failures',?)",(encode((recent+[row])[-8:]),))

    def metrics(self):
        count,size=self.db.execute('SELECT count(*),COALESCE(sum(length(v)),0) FROM delivery_tasks').fetchone()
        previous=self.db.execute("SELECT v FROM delivery_meta WHERE k='previous_failed_generation'").fetchone()
        return dict(pending_rows=count,pending_bytes=size,local_audit_pending=0,
            local_audit_pending_scope='confirmed sync RPC drains all bounded segment queues',
            journal_bytes=self.path.stat().st_size,journal_limit_bytes=32*1024*1024,
            previous_failed_generation=json.loads(previous[0]) if previous else None)

    def close(self):self.db.close()


class ReliableL2AuditIO(ReliableExceptionIO):
    def __init__(self,operation,*,owner,**options):
        super().__init__(operation,owner=owner,journal_factory=L2DeliveryJournal,decode_body=lambda body:body,
            retain_rejection_refs=True,rotate_rejection_segments=True,**options)
