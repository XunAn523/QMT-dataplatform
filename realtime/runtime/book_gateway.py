"""Derived-only adapter for the existing public WS app; original routes untouched.

All subscription/offer/read calls belong to the gateway event loop. Byte/age
queues and owner selection are independent per consumer/partition. No conflation.
"""
import asyncio
from collections import OrderedDict
import hashlib
import json
from time import perf_counter_ns, time_ns

from realtime.runtime.book_bounded_queue import BoundedBookQueue
from realtime.runtime.book_capacity import integer
from realtime.streaming import SourceCatalog, SourceCapability, FeedKind, StreamKind
from realtime.streaming.contracts import RealtimeContractError
from realtime.streaming.hub import RealtimeHub, StreamSubscription


class _QueuedBookEvent(bytes):
    """Immutable budgeted wire bytes carrying the private projected event.

    The queue accounts the exact JSON size and retains immutable bytes, while
    the gateway send loop can reuse the event it just projected instead of
    decoding those bytes immediately.  The shared public app still performs
    its normal final encoding and strips private underscore-prefixed fields.
    """
    def __new__(cls,wire,event):
        value=super().__new__(cls,wire)
        value.event=event
        return value


def _payload_wire_hash(publication):
    """Hash the codec's already canonical public payload bytes exactly once."""
    if not isinstance(publication.payload,bytes):
        raise ValueError("book_public_payload_bytes")
    return hashlib.sha256(publication.payload).hexdigest()


class BookSubscription:
    def __init__(self,identity,request,*,max_items,max_bytes,max_age_ns,clock):
        self.subscription_id,self.request,self.clock=identity,request,clock
        self.capacity=max_items
        self.replayed_count=0
        self._queue=BoundedBookQueue(max_items=max_items,max_bytes=max_bytes,max_age_ns=max_age_ns)
        self._event=asyncio.Event()
        self._closed=False
        self._resync_sent=False
        self._symbols=frozenset(request.symbols)

    @property
    def needs_resync(self): return self._queue.failure is not None

    def offer(self,message,context):
        if self._closed or message["source_id"]!=self.request.source_id or message["payload"].get("symbol") not in self._symbols:
            return False
        event=StreamSubscription._project(self,message)
        event=dict(event,subscription_id=self.subscription_id,_book_context=dict(context))
        public_event={key:value for key,value in event.items() if not key.startswith("_")}
        wire=_QueuedBookEvent(
            json.dumps(public_event,ensure_ascii=False,allow_nan=False,separators=(",",":")).encode(),
            event,
        )
        now=self.clock()
        result=self._queue.offer(wire,entered_ns=now,now_ns=now)
        self._event.set()
        return result

    def require_resync(self,reason):
        self._queue.fail(reason)
        self._event.set()

    def try_next_message(self):
        if self._closed: return None
        wire=self._queue.take(now_ns=self.clock())
        if self.needs_resync and not self._resync_sent:
            self._resync_sent=True
            return dict(event_type="control.resync_required",event_id=self.subscription_id+":resync",
                        subscription_id=self.subscription_id,source_id=self.request.source_id,stream="l2-book",
                        published_at_utc_ns=time_ns(),payload=dict(reason="consumer_queue_full"))
        return wire.event if wire is not None else None

    async def next_message_async(self,timeout_seconds):
        value=self.try_next_message()
        if value is not None or self._closed: return value
        self._event.clear()
        try: await asyncio.wait_for(self._event.wait(),timeout_seconds)
        except asyncio.TimeoutError: return None
        return self.try_next_message()

    def close(self):
        self._closed=True
        self._queue.fail("connection_closed")
        self._event.set()


class BookGateway:
    def __init__(self,routes,*,max_connections=64,max_items=1024,max_bytes=8*1024**2,
                 max_age_ns=250000,clock=perf_counter_ns):
        integer(max_connections,"connections",minimum=1)
        if max_connections>1024 or max_connections*max_bytes>2*1024**3:
            raise ValueError("gateway_aggregate_queue_budget")
        self.routes,self.clock=routes,clock
        self.bounds=dict(max_items=max_items,max_bytes=max_bytes,max_age_ns=max_age_ns,clock=clock)
        # Validate even when no clients have subscribed.
        BoundedBookQueue(max_items=max_items,max_bytes=max_bytes,max_age_ns=max_age_ns)
        self.max_connections=max_connections
        self.catalog=SourceCatalog((SourceCapability(source_id="qmt",enabled=True,
            feeds=frozenset((FeedKind.L2_QUOTE,FeedKind.L2_ORDER,FeedKind.L2_TRANSACTION)),
            max_depth=10,allowed_symbols=frozenset(routes.assignment)),))
        self.hub=self
        self.clients={}
        self._next_id=1
        self.owners={}
        self._seen=OrderedDict()
        # One non-evicting floor per approved symbol. Identity-cache eviction or
        # a new owner must never make old public output eligible again.
        self._floors={}
        self.sequence_regressions=0
        self.conflicts=self.duplicates=self.stale_epoch=self.adopted=0
        self.failed_partitions=set()

    subscribed_message=staticmethod(RealtimeHub.subscribed_message)

    def activate(self,partition,replica,epoch):
        integer(partition,"partition"); integer(epoch,"epoch",minimum=1)
        if partition>=self.routes.partitions or replica not in ("r0","r1"):
            raise ValueError("gateway_owner")
        previous=self.owners.get(partition)
        if previous and epoch<=previous[1]: raise ValueError("owner_epoch_must_advance")
        self.owners[partition]=(replica,epoch)
        self.failed_partitions.discard(partition)
        for key in tuple(self._seen):
            if key[0]==partition: del self._seen[key]

    def subscribe(self,request):
        self.catalog.validate_subscription(request)
        if request.stream is not StreamKind.L2_BOOK:
            raise RealtimeContractError("private book gateway serves only l2-book")
        if len(self.clients)>=self.max_connections: raise RealtimeContractError("book connection capacity")
        identity="sub-"+str(self._next_id); self._next_id+=1
        subscription=BookSubscription(identity,request,**self.bounds)
        self.clients[identity]=subscription
        return subscription

    def unsubscribe(self,identity):
        subscription=self.clients.pop(identity,None)
        if subscription is not None: subscription.close()

    def accept(self,publication,*,received_ns=None):
        partition=publication.partition
        if (publication.route!=self.routes.sha256 or partition in self.failed_partitions or
            (publication.replica,publication.epoch)!=self.owners.get(partition)):
            # A shadow of the current epoch may be compared but is never authoritative.
            selected=self.owners.get(partition)
            if not selected or publication.epoch!=selected[1] or publication.route!=self.routes.sha256:
                self.stale_epoch+=1
                return False
        envelope=publication.envelope()
        if envelope["stream"]!="l2-book" or envelope["event_type"]!="l2.book" or envelope["source_id"]!="qmt":
            raise ValueError("book_public_contract")
        if self.routes.partition(envelope["payload"].get("symbol"))!=partition:
            raise ValueError("book_symbol_partition")
        if partition in self.failed_partitions: return False
        key=(partition,publication.key)
        hashed=_payload_wire_hash(publication)
        previous=self._seen.get(key)
        if previous and previous[0]!=hashed:
            self.conflicts+=1; self.failed_partitions.add(partition)
            for sub in self.clients.values():
                if any(self.routes.partition(symbol)==partition for symbol in sub.request.symbols):
                    sub.require_resync("replica_payload_conflict")
            return False
        authoritative=(publication.authoritative and (publication.replica,publication.epoch)==self.owners.get(partition))
        if previous and previous[1] and authoritative:
            self.duplicates+=1
            return False
        if key not in self._seen and len(self._seen)>=65536: self._seen.popitem(last=False)
        self._seen[key]=(hashed,bool(authoritative or (previous and previous[1])))
        if not authoritative: return False
        body=envelope["payload"]
        symbol=body["symbol"]
        source_epoch=(body.get("source_id"),body.get("source_session_id"),body.get("source_generation"))
        sequence=integer(body.get("book_sequence"),"book_sequence")
        floor=self._floors.get(symbol)
        if floor is not None:
            if (source_epoch,sequence,publication.key,hashed)==floor:
                self.duplicates+=1
                return False
            if source_epoch!=floor[0] or sequence<=floor[1]:
                self.sequence_regressions+=1
                self.failed_partitions.add(partition)
                for sub in self.clients.values():
                    if symbol in sub.request.symbols: sub.require_resync("public_sequence_regression")
                return False
        self._floors[symbol]=(source_epoch,sequence,publication.key,hashed)
        context=dict(key=publication.key,partition=partition,replica=publication.replica,
                     epoch=publication.epoch,route=publication.route,e0=publication.e0,
                     stages={**publication.timestamps,"E0":publication.e0,
                             "T8":self.clock() if received_ns is None else received_ns})
        for sub in tuple(self.clients.values()): sub.offer(envelope,context)
        self.adopted+=1
        return True

    def snapshot(self):
        return dict(active_ws_connections=len(self.clients),adopted=self.adopted,conflicts=self.conflicts,
                    duplicates=self.duplicates,stale_epoch=self.stale_epoch,
                    sequence_regressions=self.sequence_regressions,
                    failed_partitions=sorted(self.failed_partitions),
                    consumer_resync_required=sum(sub.needs_resync for sub in self.clients.values()))
