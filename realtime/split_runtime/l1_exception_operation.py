"""Exact L1 exception write/readback operation, independently fault-testable."""
from realtime.split_runtime.io_evidence import stage_call
from realtime.split_runtime.storage import ExceptionLog


class L1ExceptionOperation:
    def __init__(self,owner,storage):self.owner,self.storage,self.log=owner,storage,None

    def __call__(self,key,value):
        if self.log is None:self.log=stage_call('local_journal_open',ExceptionLog,self.owner,aggregate=True)
        if key.startswith('loss:'):
            if stage_call('local_review_read',self.log.is_cleared,value['row']['incident_id']):return 'CONFIRMED'
            return stage_call('clickhouse_loss_write_readback',self.storage.write,
                'exception:loss',dict(lane='l1',row=value['row']))
        if key!='sync':stage_call('local_aggregate',self.log.record_aggregate,key,value,allow_covered=True)
        rows=stage_call('local_pending_read',self.log.pending,limit=32)
        batch=getattr(self.storage,'write_exception_batch',None)
        result=batch('l1',rows) if rows and callable(batch) else None
        overall='CONFIRMED'
        for row in rows:
            actual=result or stage_call('clickhouse_exception_write_readback',self.storage.write,
                'exception:'+row['incident_id'],dict(lane='l1',row=row))
            if actual=='CONFIRMED':stage_call('local_confirm',self.log.confirm,row)
            else:overall=actual
        return overall

    def close(self):
        if self.log is not None:self.log.close()
