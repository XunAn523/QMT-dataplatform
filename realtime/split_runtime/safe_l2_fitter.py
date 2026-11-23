"""Isolated split-L2 fitter: native quantities, proven cuts, conservative deltas.

Retained legacy fitters keep their implementation and checkpoint namespace.
Unknown contracts publish known quote state with PARTIAL instead of guessing.
"""
from collections import defaultdict
from dataclasses import dataclass
import math

from realtime.streaming.contracts import L2BookEvent,PriceLevel,RealtimeContractError
from realtime.streaming.l2_checkpoint import L2CheckpointError
from realtime.streaming.l2_fit import L2Fitter,_BookState,_PriceBook,_OrderState
from realtime.split_runtime.l2_price_grid import PriceGrid,PriceGridError,encode_event
from realtime.split_runtime.l2_book_policy import PROFILE,WORKING_PROFILE
from realtime.split_runtime.l2_quantity import normalize_event,QuantityContractError,MAX_EXACT_SHARES


@dataclass(slots=True)
class _Delta:
    event: object
    sequence: int
    before: dict
    received: int
    size: int


class _CachedPriceBook(_PriceBook):
    """Two immutable top views; snapshot dictionaries remain independently owned."""
    __slots__=('_top_cache',)

    def __init__(self,values=()):
        super().__init__(values);self._top_cache={}

    @classmethod
    def from_owned_book(cls,book):
        value=cls.__new__(cls)
        value._adopt(book);value._top_cache={}
        return value

    def __setitem__(self,key,value):
        super().__setitem__(key,value);self._top_cache.clear()

    def __delitem__(self,key):
        super().__delitem__(key);self._top_cache.clear()

    def clear(self):
        super().clear();self._top_cache.clear()

    def top(self,depth,*,reverse):
        previous=self._top_cache.get(reverse)
        if previous is None or previous[0]!=depth:
            previous=(depth,tuple(super().top(depth,reverse=reverse)))
            self._top_cache[reverse]=previous
        return previous[1]


class SafeL2Fitter(L2Fitter):
    def live_baseline(self,raw):
        state=self._states.get((raw.source_id,raw.symbol,raw.source_generation))
        return bool(state is not None and state.has_baseline and state.source_session_id==raw.source_session_id)

    def __init__(self,*,policy,**kwargs):
        self.policy=policy;self._scope=frozenset(policy.symbols)
        self._publication_sequence_floors={}
        self._grids={s:PriceGrid(t) for s,t in policy.price_ticks}
        self._policy_reasons={s:tuple(policy.reasons(s)) for s in policy.symbols}
        enabled=kwargs.pop('checkpoint_writes_enabled',True)
        # Construction/migration never rewrites or deletes original checkpoints.
        # Legacy superclass only recognizes its storage/alignment profile. The
        # isolated methods below own the newer user-approved boundary behavior.
        legacy_profile=PROFILE if policy.snapshot_profile==WORKING_PROFILE else policy.snapshot_profile
        super().__init__(snapshot_profile=legacy_profile,checkpoint_writes_enabled=False,**kwargs)
        self._checkpoint_writes_enabled=enabled

    def seed_public_sequence(self,value):
        """Carry identity counters across a unit cutover, never old quantities."""
        symbol=value.get('symbol');session=value.get('source_session_id')
        generation=value.get('source_generation');sequence=value.get('book_sequence')
        if (symbol not in self._scope or not isinstance(session,str) or not session
                or len(session)>256 or type(generation) is not int or generation<=0
                or type(sequence) is not int or not 0<sequence<2**63-1):return False
        previous=self._publication_sequence_floors.get(symbol)
        if previous is not None and (generation<previous[1] or
                generation==previous[1] and (session!=previous[0] or sequence<previous[2])):return False
        self._publication_sequence_floors[symbol]=(session,generation,sequence)
        return True

    def _levels_to_book(self,levels):
        return _CachedPriceBook.from_owned_book(super()._levels_to_book(levels))

    def _register_state(self,state):
        for side in ('bids','asks'):
            book=getattr(state,side)
            if not isinstance(book,_CachedPriceBook):setattr(state,side,_CachedPriceBook(book.items()))
        return super()._register_state(state)

    def apply(self,raw):
        if raw.symbol not in self._scope:raise RealtimeContractError('unapproved L2 policy symbol')
        event=raw.l2_book_event;update=raw.l2_update
        if event is None and update is None:return None
        if event is None and update.operation=='snapshot':
            event=L2BookEvent(update.event_time_ns,'quote',bids=update.bids,asks=update.asks)
        moment=event.event_time_ns if event is not None else update.event_time_ns
        key=raw.source_id,raw.symbol,raw.source_generation;state=self._states.get(key)
        if state is None:
            retained=self._generations_by_source_symbol.get((raw.source_id,raw.symbol))
            if retained and raw.source_generation<max(retained):raise RealtimeContractError('L2 generation regression')
            state=_BookState(raw.source_id,raw.source_session_id,raw.symbol,raw.exchange,
                raw.source_generation,raw.source_field_schema_revision)
            floor=self._publication_sequence_floors.get(raw.symbol)
            if floor is not None and floor[:2]==(raw.source_session_id,raw.source_generation):
                state.book_sequence=floor[2]
            state.applied_event_time_ns=state.applied_received_at_utc_ns=0
            self._register_state(state)
        if state.source_session_id!=raw.source_session_id or state.field_schema_revision!=raw.source_field_schema_revision:
            self._degrade(state,'source_identity_or_field_revision_conflict',quality_state='QUARANTINED')
            state.has_baseline=False;state.orders.clear();state.recent.clear();state.recent_bytes=0
            return self._snapshot(state)
        if raw.source_sequence<=state.last_source_sequence:return None
        prior=state.last_feed_sequence.get(raw.feed_kind)
        broken=prior is not None and raw.feed_sequence!=prior+1
        if broken:
            self._degrade(state,'input_sequence_gap',quality_state='GAP');state.has_baseline=False
            state.orders.clear();state.recent.clear();state.recent_bytes=0
            state.history_floor_ns=max(state.history_floor_ns,state.last_event_time_ns)
        previous_time=state.feed_event_times.get(raw.feed_kind,0)
        state.last_source_sequence=raw.source_sequence;state.last_feed_sequence[raw.feed_kind]=raw.feed_sequence
        state.last_event_time_ns=moment;state.last_received_at_utc_ns=raw.received_at_utc_ns
        state.lineage_sequence_end=raw.source_sequence
        was_quote=state.calibrated_by_quote
        self._mark_trigger(state,raw,event,update);state.calibrated_by_quote=was_quote
        if state.quality_state=='QUARANTINED':
            self._save_state(state);return self._snapshot(state)
        try:
            event=self._encode(normalize_event(event,self.policy),state.symbol) if event is not None else None
        except QuantityContractError:
            self._degrade(state,'quantity_contract_invalid');state.history_floor_ns=max(state.history_floor_ns,moment)
            event=None
        except (PriceGridError,RealtimeContractError):
            self._degrade(state,'price_grid_invalid');state.history_floor_ns=max(state.history_floor_ns,moment)
            event=None
        if previous_time and moment<previous_time:
            self._degrade(state,'event_time_regression')
        elif event is None:
            self._degrade(state,'increment_contract_unverified')
        elif event.kind=='quote':
            self._calibrate_safe(state,event,raw)
        elif (self.policy.snapshot_profile==WORKING_PROFILE and state.has_baseline
                and event.event_time_ns<=state.snapshot_time_ns):
            # Source absolute time owns the cut. Equal time is quote-priority
            # but remains ambiguous; receipt order is never a substitute.
            if event.event_time_ns==state.snapshot_time_ns:self._degrade(state,'snapshot_boundary_ambiguous')
        elif not self.policy.can_increment(state.symbol):
            if event.kind=='order' and event.price==0:self._degrade(state,'unpriced_market_order')
            self._degrade(state,'increment_contract_unverified')
        elif not state.has_baseline:
            self._degrade(state,'baseline_quote_required',quality_state='WARMING')
        elif event.event_time_ns<=state.snapshot_time_ns:
            self._degrade(state,'snapshot_boundary_ambiguous')
        else:
            self._append_delta(state,event,raw.source_sequence,raw.received_at_utc_ns)
            if self._apply_delta(state,event):self._applied(state,event.event_time_ns,raw.received_at_utc_ns,quote=False)
        state.feed_event_times[raw.feed_kind]=max(previous_time,moment)
        if broken:self._degrade(state,'input_sequence_gap',quality_state='GAP')
        state.book_sequence+=1;self._save_state(state)
        return self._snapshot(state)

    def _encode(self,event,symbol):
        grid=self._grids.get(symbol)
        if grid is not None:return encode_event(event,grid)
        # Without an approved grid preserve native prices, never guess a tick.
        for rows in (event.bids,event.asks):
            seen=set()
            for row in rows:
                if (isinstance(row.price,bool) or not math.isfinite(row.price) or row.price<=0
                        or isinstance(row.quantity,bool) or not math.isfinite(row.quantity) or row.quantity<0
                        or row.price in seen):raise PriceGridError('invalid native quote')
                seen.add(row.price)
        if event.kind!='quote' and (not math.isfinite(event.price) or not math.isfinite(event.quantity)):
            raise PriceGridError('invalid native delta')
        return event

    def _applied(self,state,moment,received,*,quote):
        if moment>=getattr(state,'applied_event_time_ns',0):
            state.applied_event_time_ns=moment;state.applied_received_at_utc_ns=received
        state.calibrated_by_quote=quote

    def _append_delta(self,state,event,sequence,received):
        ids={event.order_id,event.buy_order_id,event.sell_order_id}-{None}
        before={i:state.orders[i].copy() if i in state.orders else None for i in ids}
        body=repr((event,before));size=len(body) if body.isascii() else len(body.encode())
        size+=64
        state.recent.append(_Delta(event,sequence,before,received,size));state.recent_bytes+=size
        high=max(event.event_time_ns,*state.feed_event_times.values(),0)
        while state.recent and (len(state.recent)>self._max_recent_events or state.recent_bytes>self._max_recent_bytes
                or high-state.recent[0].event.event_time_ns>self._recent_window_ns):
            old=state.recent.popleft();state.recent_bytes-=old.size
            state.history_floor_ns=max(state.history_floor_ns,old.event.event_time_ns)

    def _calibrate_safe(self,state,event,raw):
        cut=event.event_time_ns
        if cut<state.snapshot_time_ns:
            self._degrade(state,'snapshot_history_unavailable');return
        proven=self.policy.can_increment(state.symbol)
        if proven and cut<state.history_floor_ns:
            self._degrade(state,'snapshot_history_unavailable');return
        equal_boundary=(self.policy.snapshot_profile==WORKING_PROFILE
                        and any(d.event.event_time_ns==cut for d in state.recent))
        after=[d for d in state.recent if d.event.event_time_ns>cut] if proven else []
        if any((a.sequence>=b.sequence if self.policy.working_increment
                else a.event.event_time_ns>=b.event.event_time_ns) for a,b in zip(after,after[1:])):
            self._degrade(state,'snapshot_increment_order_ambiguous');return
        if proven and getattr(state,'applied_event_time_ns',0)>cut and not after:
            self._degrade(state,'snapshot_history_unavailable');return
        try:bids=self._levels_to_book(event.bids);asks=self._levels_to_book(event.asks)
        except RealtimeContractError:
            self._degrade(state,'price_grid_invalid');return
        # Private order ownership transfers to reconciliation. Public snapshots
        # contain values, never these mutable references. Validate first so a bad
        # quote cannot mutate the live order map; copy only replay preimages.
        orders=state.orders if proven else {}
        state.bids,state.asks=bids,asks;state.orders={}
        for delta in reversed(after):
            for i,o in delta.before.items():
                if o is None:orders.pop(i,None)
                else:orders[i]=o.copy()
        state.has_baseline=True;state.quality_state='READY';state.reason=None;state.quality_reasons.clear()
        state.lineage_sequence_start=raw.source_sequence;state.snapshot_time_ns=cut
        state.history_floor_ns=max(state.history_floor_ns,cut);state.recent.clear();state.recent_bytes=0
        state.applied_event_time_ns=0;self._applied(state,cut,raw.received_at_utc_ns,quote=True)
        totals=defaultdict(float)
        for o in orders.values():totals[(o.side,o.price)]+=o.remaining
        for i,o in orders.items():
            book=state.bids if o.side=='bid' else state.asks
            if o.price in book and totals[(o.side,o.price)]<=book[o.price]:state.orders[i]=o
            else:self._degrade(state,'snapshot_order_reference_unproven')
        for delta in after:
            self._append_delta(state,delta.event,delta.sequence,delta.received)
            if self._apply_delta(state,delta.event):self._applied(state,delta.event.event_time_ns,delta.received,quote=False)
        if equal_boundary:self._degrade(state,'snapshot_boundary_ambiguous')

    def _can_consume(self,state,orders,quantity):
        for order in orders:
            if quantity>order.remaining:self._degrade(state,'order_remaining_underflow');return False
            book=state.bids if order.side=='bid' else state.asks
            if quantity>book.get(order.price,0):self._degrade(state,'book_level_underflow');return False
        return True

    @staticmethod
    def _consume(state,key,quantity):
        order=state.orders[key];book=state.bids if order.side=='bid' else state.asks
        remaining=book[order.price]-quantity
        if remaining:book[order.price]=remaining
        else:book.pop(order.price)
        order.remaining-=quantity
        if not order.remaining:del state.orders[key]

    def _apply_delta(self,state,event):
        if event.kind=='order':
            if event.direction in (1,2):
                if event.price==0:self._degrade(state,'unpriced_market_order');return False
                if event.order_id in state.orders:self._degrade(state,'order_identity_reused');return False
                side='bid' if event.direction==1 else 'ask';book=state.bids if side=='bid' else state.asks
                if (len(state.orders)>=self._max_orders or event.price not in book and len(book)>=self._max_book_levels_per_side):
                    self._degrade(state,'order_reference_capacity');return False
                total=book.get(event.price,0)+event.quantity
                if self.policy.schema=='l2-book-policy.v2' and total>MAX_EXACT_SHARES:
                    self._degrade(state,'quantity_contract_invalid');return False
                if not math.isfinite(total):self._degrade(state,'book_level_underflow');return False
                book[event.price]=total;state.orders[event.order_id]=_OrderState(side,event.price,event.quantity);return True
            order=state.orders.get(event.order_id)
            if order is None:self._degrade(state,'unmatched_cancel_reference');return False
            if order.side!=('bid' if event.direction==3 else 'ask'):
                self._degrade(state,'order_reference_side_mismatch');return False
            if not self._can_consume(state,(order,),event.quantity):return False
            self._consume(state,event.order_id,event.quantity);return True
        references=[(i,side) for i,side in ((event.buy_order_id,'bid'),(event.sell_order_id,'ask')) if i is not None]
        if event.trade_flag==3 and len(references)!=1:
            self._degrade(state,'ambiguous_cancel_reference');return False
        if len({i for i,_ in references})!=len(references):
            self._degrade(state,'trade_reference_side_mismatch');return False
        found=[]
        for key,side in references:
            order=state.orders.get(key)
            if order is not None:
                if order.side!=side:self._degrade(state,'trade_reference_side_mismatch');return False
                found.append(key)
        if len(found)!=len(references):
            self._degrade(state,'unmatched_szse_cancel_reference' if event.trade_flag==3 else 'unmatched_trade_reference')
        if not found or not self._can_consume(state,[state.orders[i] for i in found],event.quantity):return False
        for key in found:self._consume(state,key,event.quantity)
        return True

    def _snapshot(self,state):
        result=super()._snapshot(state);grid=self._grids.get(state.symbol)
        if self.policy.schema=='l2-book-policy.v2':result['book_sequence']=state.book_sequence
        if grid is not None:
            for side in ('bids','asks'):
                result[side]=[dict(row,price=grid.price(int(row['price']))) for row in result[side]]
        reasons=set(result['quality_reasons']);reasons.update(self._policy_reasons[state.symbol])
        result['book_source_time_ns']=getattr(state,'applied_event_time_ns',0) or None
        result['book_sdk_received_time_ns']=getattr(state,'applied_received_at_utc_ns',0) or None
        if result['book_source_time_ns'] is None:reasons.add('book_state_time_unverified')
        result['quality_reasons']=sorted(reasons)
        if reasons:
            result['quality']='PARTIAL'
            if result['quality_state']=='READY':result['quality_state']='PARTIAL'
        return result

    def _checkpoint_document(self,state):
        result=dict(schema='split-safe-book.v1',policy_sha256=self.policy.sha256,state=super()._checkpoint_document(state),
            applied_event_time_ns=getattr(state,'applied_event_time_ns',0),
            applied_received_at_utc_ns=getattr(state,'applied_received_at_utc_ns',0))
        if self.policy.working_increment:
            result.update(schema='split-safe-book.v2',execution_contract_sha256=self.policy.execution_contract_sha256)
        return result

    def _restore_state(self,document):
        if document.get('schema') in ('split-safe-book.v1','split-safe-book.v2'):
            fields={'schema','policy_sha256','state','applied_event_time_ns','applied_received_at_utc_ns'}
            if document['schema']=='split-safe-book.v2':fields.add('execution_contract_sha256')
            if (set(document)!=fields or document['policy_sha256']!=self.policy.sha256
                    or document.get('execution_contract_sha256')!=self.policy.execution_contract_sha256):
                raise L2CheckpointError('L2 checkpoint policy changed')
            state=super()._restore_state(document['state'])
            for name in ('applied_event_time_ns','applied_received_at_utc_ns'):
                value=document[name]
                if type(value) is not int or value<0:raise L2CheckpointError('invalid state time')
                setattr(state,name,value)
            if state.symbol not in self._scope or bool(state.applied_event_time_ns)!=bool(state.applied_received_at_utc_ns):
                raise L2CheckpointError('invalid checkpoint scope or paired state time')
            if state.symbol in self._grids:
                for book in (state.bids,state.asks):
                    if any(not float(p).is_integer() or not 0<p<2**53 for p in book):raise L2CheckpointError('invalid integer price checkpoint')
            return state
        reader=L2Fitter(max_depth=self._max_depth,snapshot_profile=document.get('alignment_profile'),
            max_orders=self._max_orders,checkpoint_writes_enabled=False)
        state=reader._restore_state(document);grid=self._grids.get(state.symbol)
        if state.symbol not in self._scope:raise L2CheckpointError('legacy checkpoint outside policy scope')
        if self.policy.schema=='l2-book-policy.v2':
            # Legacy quantities can be native, mixed, or already converted.
            # Keep the checkpoint original and wait for a new quote, not x100.
            state.bids,state.asks=_PriceBook(),_PriceBook()
            self._degrade(state,'quantity_contract_changed')
        elif grid is not None:
            try:
                books=[]
                for old in (state.bids,state.asks):
                    values={grid.key(p):q for p,q in old.items()}
                    if len(values)!=len(old):raise PriceGridError('legacy duplicate normalized level')
                    books.append(_PriceBook(values))
                state.bids,state.asks=books
            except PriceGridError:raise L2CheckpointError('legacy checkpoint price grid requires review') from None
        state.orders.clear();state.recent.clear();state.recent_bytes=0;state.has_baseline=False
        state.applied_event_time_ns=state.applied_received_at_utc_ns=0
        self._degrade(state,'checkpoint_policy_changed')
        return state
