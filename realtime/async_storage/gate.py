"""The shared PG publication authority, with an optional retained day quota."""
from dataclasses import asdict
from datetime import date
from uuid import uuid4
from .metadata import DecisionKey,canonical,Conflict,Backpressure


class AsyncOneShotGate:
    @classmethod
    async def open(cls,store,*,trading_date,max_entries):
        if date.fromisoformat(trading_date).isoformat()!=trading_date or type(max_entries) is not int or not 1<=max_entries<=10000000:
            raise ValueError('canonical day and bounded publication capacity required')
        self=cls();self.store,self.day=store,trading_date
        async def apply(db):
            await db.execute('SELECT pg_advisory_xact_lock(hashtextextended($1,30))',store.metadata.deployment+':'+trading_date)
            count=await db.fetchval('SELECT count(*) FROM qmt_storage.decisions WHERE deployment=$1 AND trading_date=$2',
                                   store.metadata.deployment,date.fromisoformat(trading_date))
            if count>max_entries:raise Conflict('existing publication keys exceed proposed capacity')
            await db.execute('INSERT INTO qmt_storage.publication_limits VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING',
                             store.metadata.deployment,date.fromisoformat(trading_date),max_entries,count)
            old=await db.fetchval('SELECT max_entries FROM qmt_storage.publication_limits WHERE deployment=$1 AND trading_date=$2',
                                 store.metadata.deployment,date.fromisoformat(trading_date))
            if old!=max_entries:raise Conflict('publication capacity configuration changed')
            return dict(initialized=True)
        await store.metadata._operation('gate-open:'+uuid4().hex,'publication_limit',dict(day=trading_date,maximum=max_entries),apply)
        return self

    async def reserve(self,**value):
        key=DecisionKey(**value);key.validate()
        if key.trading_date!=self.day:raise ValueError('publication belongs to another day')
        async with self.store.metadata._transaction() as db:
            used=await db.fetchval('SELECT 1 FROM qmt_storage.decisions WHERE deployment=$1 AND trading_date=$2 AND symbol=$3 '
                'AND period=$4 AND label_ns=$5',self.store.metadata.deployment,date.fromisoformat(self.day),key.symbol,key.period,key.label_ns)
            if used:return False
            limit=await db.fetchrow('SELECT used,max_entries FROM qmt_storage.publication_limits WHERE deployment=$1 AND trading_date=$2',
                self.store.metadata.deployment,date.fromisoformat(self.day))
            if limit['used']>=limit['max_entries']:raise Backpressure('publication key capacity')
        receipt=await self.store.append('gate:'+self.day,canonical(asdict(key)),control=True,recovery=False)
        result=await self.store.metadata.reserve('reserve:'+receipt.receipt_id,(key,),receipt.receipt_id,receipt.payload_sha256)
        return result.value['won'][0]
