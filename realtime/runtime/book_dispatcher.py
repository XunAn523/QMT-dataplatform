"""Private finite per-partition dispatch. Never changes source subscriptions."""
from realtime.runtime.book_bounded_queue import BoundedBookQueue
from realtime.runtime.book_partition import Packet
from realtime.streaming import RawGap, FeedKind


class BookDispatcher:
    def __init__(self, routes, *, max_items, max_bytes, max_age_ns):
        self.routes = routes
        self.queues = {p:BoundedBookQueue(max_items=max_items,max_bytes=max_bytes,max_age_ns=max_age_ns)
                       for p in range(routes.partitions)}
        self.sequences = dict.fromkeys(self.queues,0)
        self.rejected_unknown = self.ignored_feed = self.input_count = 0

    def offer(self,fact,*,now_ns,received_ns=None):
        self.input_count += 1
        if fact.feed_kind not in (FeedKind.L2_QUOTE,FeedKind.L2_ORDER,FeedKind.L2_TRANSACTION):
            self.ignored_feed += 1
            return ()
        if isinstance(fact,RawGap) and fact.symbol is None:
            targets=tuple(self.queues)
        else:
            p=self.routes.partition(fact.symbol)
            if p is None:
                self.rejected_unknown += 1
                return ()
            targets=(p,)
        accepted=[]
        for p in targets:
            self.sequences[p] += 1
            received=now_ns if received_ns is None else received_ns
            packet=Packet.from_fact(fact,route=self.routes.sha256,partition=p,
                                    dispatch_sequence=self.sequences[p],e0=received)
            if self.queues[p].offer(packet.encode(),entered_ns=received,now_ns=now_ns):
                accepted.append(p)
        return tuple(accepted)

    def take(self,partition,*,now_ns):
        wire=self.queues[partition].take(now_ns=now_ns)
        return Packet.decode(wire) if wire is not None else None

    def replace_routes(self,*args,**kwargs):
        raise RuntimeError("cold_fenced_rebalance_required_no_live_hash_modulus_change")
