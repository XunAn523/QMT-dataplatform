"""QMT auction: traded OHLC, or a proved zero-volume latest-price Bar."""
from decimal import Decimal, localcontext
from datetime import datetime
from zoneinfo import ZoneInfo
import re

from realtime.intraday_quote_bars.opening_auction import AuctionError, OpeningAuction
from realtime.intraday_quote_bars.rollup import MinuteBar, _decimal
from realtime.intraday_quote_bars.snapshot_minute import MinuteFact, _validate_fact
from realtime.intraday_quote_bars.qmt_l1_units import QMT_L1_UNIT_CONTRACTS,QMT_L1_PRECISE_UNITS

POLICY = 'qmt-zero-volume-flat.v3'
SCHEMA = 'l1-auction-observed-state.v3'
_EXTRA = {'observed_zero', 'trade_count', 'traded_open', 'traded_close', 'traded_high',
          'traded_low', 'explicit_gap', 'sequence_gap', 'counter_inconsistent', 'zero_counter_anchor',
          'latest_zero_counter', 'price_reference'}


class ObservedOpeningAuction(OpeningAuction):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        if self.unit_contract not in QMT_L1_UNIT_CONTRACTS:
            raise AuctionError('observed QMT auction requires native L1 units')
        self._observed_zero = None
        self._zero_counter_anchor = None
        self._latest_zero_counter = None
        self._price_reference = None
        self._trade_count = 0
        self._traded_open = self._traded_close = None
        self._traded_high = self._traded_low = None
        self._explicit_gap = self._sequence_gap = self._counter_inconsistent = False

    def mark_gap(self):
        super().mark_gap()
        self._explicit_gap = True

    def _validate_counter_anchor(self, proof):
        keys={'symbol','generation','sequence','source_session_id','event_time_ns','received_at_utc_ns',
              'event_id','raw_sha256','cumulative_volume','cumulative_amount'}
        if (not isinstance(proof,dict) or set(proof)!=keys or proof['symbol']!=self.symbol
                or type(proof['generation']) is not int or proof['generation']!=self.generation
                or type(proof['sequence']) is not int or proof['sequence']<=0
                or type(proof['event_time_ns']) is not int or not self.start_ns<=proof['event_time_ns']<self.end_ns
                or type(proof['received_at_utc_ns']) is not int
                or any(not isinstance(proof[k],str) or not 1<=len(proof[k])<=128 for k in ('source_session_id','event_id'))
                or not isinstance(proof['raw_sha256'],str) or not re.fullmatch('[0-9a-f]{64}',proof['raw_sha256'])
                or proof['cumulative_volume']!='0' or proof['cumulative_amount']!='0'):
            raise AuctionError('invalid zero-counter proof')

    def _zero_progress(self, proof):
        previous = self._latest_zero_counter
        if previous is not None:
            if proof['source_session_id'] != previous['source_session_id']:
                raise AuctionError('zero-counter source session changed')
            if proof['sequence'] <= previous['sequence']:
                if proof == previous: return False
                raise AuctionError('conflicting or reordered zero-counter proof')
        return True

    def observe_reference(self, fact):
        """Keep one positive current-day preauction price, never old-day data."""
        if self._finished: raise AuctionError('auction is already finalized')
        _validate_fact(fact, self.symbol)
        day=datetime.fromtimestamp(fact.event_time_ns//1_000_000_000,ZoneInfo('Asia/Shanghai')).date().isoformat()
        if fact.generation != self.generation or day != self.day or fact.event_time_ns >= self.start_ns:
            raise AuctionError('invalid auction price reference')
        previous=self._price_reference
        if previous is not None:
            if fact.sequence==previous.sequence and fact!=previous:
                raise AuctionError('conflicting price reference')
            if (fact.event_time_ns,fact.sequence) <= (previous.event_time_ns,previous.sequence):return False
        self._price_reference=fact
        return True

    def observe_zero(self, proof):
        if self._finished: raise AuctionError('auction is already finalized')
        self._validate_counter_anchor(proof)
        if not self._zero_progress(proof): return False
        price_basis=self._source_close or self._price_reference
        if price_basis is None:
            previous = self._latest_zero_counter
            if previous is not None:
                if proof['sequence'] != previous['sequence']+1:
                    self._sequence_gap = True
                    self.reasons.add('INPUT_GAP')
                if proof['event_time_ns'] < previous['event_time_ns']:
                    self.reasons.add('SOURCE_TIME_REORDERED')
            if self._zero_counter_anchor is None:
                self._zero_counter_anchor = dict(proof)
        else:
            # Preserve the raw zero proof separately. Only its derived price
            # comes from a positive same-day snapshot; raw WS is unchanged.
            self.accept(MinuteFact(symbol=self.symbol, event_id=proof['event_id'],
                event_time_ns=proof['event_time_ns'], sequence=proof['sequence'],
                generation=self.generation, price=price_basis.price,
                cumulative_volume=Decimal(0), cumulative_amount=Decimal(0)))
        self._latest_zero_counter = dict(proof)
        return True

    def accept(self, fact):
        previous = self._last
        if previous is None and self._latest_zero_counter is not None:
            proof = self._latest_zero_counter
            if fact.sequence != proof['sequence']+1:
                self._sequence_gap = True
                self.reasons.add('INPUT_GAP')
            if fact.event_time_ns < proof['event_time_ns']:
                self.reasons.add('SOURCE_TIME_REORDERED')
        accepted = super().accept(fact)
        if not accepted: return False
        if previous is None and fact.cumulative_volume == 0 and fact.cumulative_amount == 0:
            self._observed_zero = fact
        if previous is not None and fact.sequence > previous.sequence + 1:
            self._sequence_gap = True
        volume_delta = fact.cumulative_volume - (previous.cumulative_volume if previous else 0)
        amount_delta = fact.cumulative_amount - (previous.cumulative_amount if previous else 0)
        if (volume_delta > 0) != (amount_delta > 0):
            self._counter_inconsistent = True
        # In precise mode the share counter proves an actual execution even
        # when the coarser amount counter has not advanced in this callback.
        traded=volume_delta>0 and (amount_delta>=0 if self.unit_contract==QMT_L1_PRECISE_UNITS else amount_delta>0)
        if traded:
            key = fact.event_time_ns, fact.sequence
            if self._traded_open is None or key < (self._traded_open.event_time_ns, self._traded_open.sequence):
                self._traded_open = fact
            if self._traded_close is None or key > (self._traded_close.event_time_ns, self._traded_close.sequence):
                self._traded_close = fact
            self._traded_high = fact.price if self._traded_high is None else max(self._traded_high, fact.price)
            self._traded_low = fact.price if self._traded_low is None else min(self._traded_low, fact.price)
            self._trade_count += 1
        return True

    def checkpoint(self):
        value = super().checkpoint()
        value.update(schema=SCHEMA, observed_zero=self._fact_document(self._observed_zero),
            trade_count=self._trade_count, traded_open=self._fact_document(self._traded_open),
            traded_close=self._fact_document(self._traded_close),
            traded_high=None if self._traded_high is None else str(self._traded_high),
            traded_low=None if self._traded_low is None else str(self._traded_low),
            explicit_gap=self._explicit_gap, sequence_gap=self._sequence_gap,
            counter_inconsistent=self._counter_inconsistent,
            zero_counter_anchor=None if self._zero_counter_anchor is None else dict(self._zero_counter_anchor),
            latest_zero_counter=None if self._latest_zero_counter is None else dict(self._latest_zero_counter),
            price_reference=self._fact_document(self._price_reference))
        return value

    @classmethod
    def from_checkpoint(cls, document):
        try:
            if not isinstance(document,dict): raise AuctionError('invalid observed auction checkpoint')
            if document.get('schema') in ('l1-auction-observed-state.v1','l1-auction-observed-state.v2'):
                document={**document,'schema':SCHEMA,
                    'zero_counter_anchor':document.get('zero_counter_anchor'),
                    'latest_zero_counter':document.get('zero_counter_anchor'), 'price_reference':None}
            if document.get('schema') != SCHEMA or not _EXTRA.issubset(document):
                raise AuctionError('invalid observed auction schema')
            raw = {k:v for k,v in document.items() if k not in _EXTRA}
            raw['schema'] = 'l1-auction-state.v1'
            base = OpeningAuction.from_checkpoint(raw)
            if base.unit_contract not in QMT_L1_UNIT_CONTRACTS:
                raise AuctionError('observed auction unit mismatch')
            restored = cls.__new__(cls)
            restored.__dict__.update(base.__dict__)
            restored._price_reference=None
            reference=document['price_reference']
            if reference is not None:
                if not isinstance(reference,dict) or set(reference)!=set(MinuteFact.__dataclass_fields__):
                    raise AuctionError('invalid price reference fields')
                restored.observe_reference(MinuteFact(**{**reference,**{key:Decimal(reference[key])
                    for key in ('price','cumulative_volume','cumulative_amount')}}))
            for name in ('explicit_gap','sequence_gap','counter_inconsistent'):
                if type(document[name]) is not bool: raise AuctionError('invalid observed proof flag')
                setattr(restored, '_'+name, document[name])
            if ((restored._explicit_gap or restored._sequence_gap) and 'INPUT_GAP' not in base.reasons):
                raise AuctionError('auction checkpoint erased gap')
            def parse(value):
                if value is None: return None
                if not isinstance(value,dict) or set(value) != set(MinuteFact.__dataclass_fields__):
                    raise AuctionError('invalid observed fact fields')
                fact = MinuteFact(**{**value, **{k:Decimal(value[k]) for k in
                    ('price','cumulative_volume','cumulative_amount')}})
                _validate_fact(fact,base.symbol)
                if (fact.generation != base.generation or base._first is None
                        or not base.start_ns <= fact.event_time_ns < base.end_ns
                        or not base._first.sequence <= fact.sequence <= base._last.sequence):
                    raise AuctionError('observed fact identity mismatch')
                return fact
            zero = parse(document['observed_zero'])
            if zero is not None and (zero != base._first or zero.cumulative_volume != 0 or zero.cumulative_amount != 0):
                raise AuctionError('invalid observed zero anchor')
            count = document['trade_count']
            if type(count) is not int or not 0 <= count <= base._event_count - (1 if zero is not None else 0):
                raise AuctionError('invalid trade observation count')
            opened, closed = parse(document['traded_open']), parse(document['traded_close'])
            high = None if document['traded_high'] is None else Decimal(document['traded_high'])
            low = None if document['traded_low'] is None else Decimal(document['traded_low'])
            if not count:
                if any(v is not None for v in (opened,closed,high,low)):
                    raise AuctionError('empty trade summary has prices')
            else:
                if any(v is None for v in (opened,closed,high,low)):
                    raise AuctionError('incomplete trade summary')
                _decimal(high,positive=True);_decimal(low,positive=True)
                if (high < max(opened.price,closed.price) or low > min(opened.price,closed.price)
                        or low > high or high > base._high or low < base._low
                        or any(f.cumulative_volume <= 0 or
                            (f.cumulative_amount < 0 if base.unit_contract==QMT_L1_PRECISE_UNITS else f.cumulative_amount<=0)
                            for f in (opened,closed))
                        or (opened.event_time_ns,opened.sequence) > (closed.event_time_ns,closed.sequence)
                        or count == 1 and (opened != closed or high != low)):
                    raise AuctionError('invalid trade summary')
            restored._observed_zero,restored._trade_count = zero,count
            restored._traded_open,restored._traded_close = opened,closed
            restored._traded_high,restored._traded_low = high,low
            restored._zero_counter_anchor=document['zero_counter_anchor']
            if restored._zero_counter_anchor is not None:
                restored._validate_counter_anchor(restored._zero_counter_anchor)
                if base._first is not None and (
                        restored._zero_counter_anchor['sequence'] >= base._first.sequence or
                        restored._zero_counter_anchor['event_time_ns'] > base._first.event_time_ns):
                    raise AuctionError('zero-counter initial anchor is not before price observations')
            restored._latest_zero_counter=document['latest_zero_counter']
            latest=restored._latest_zero_counter
            if latest is not None:
                restored._validate_counter_anchor(latest)
                anchor=restored._zero_counter_anchor
                if anchor is not None and (latest['source_session_id'] != anchor['source_session_id']
                        or latest['sequence'] < anchor['sequence']):
                    raise AuctionError('invalid latest zero-counter progress')
                if base._last is not None:
                    if latest['sequence'] > base._last.sequence:
                        raise AuctionError('zero-counter progress exceeds auction facts')
                    if latest['sequence'] == base._last.sequence and (
                            latest['event_id'] != base._last.event_id or
                            latest['event_time_ns'] != base._last.event_time_ns or
                            base._last.cumulative_volume != 0 or base._last.cumulative_amount != 0):
                        raise AuctionError('zero-counter progress conflicts with last fact')
            elif restored._zero_counter_anchor is not None:
                raise AuctionError('zero-counter anchor lost its progress')
            return restored
        except (KeyError,TypeError,ValueError,ArithmeticError) as error:
            raise AuctionError('invalid observed auction checkpoint') from error

    def finish(self, *, auction_price_confirmed):
        if type(auction_price_confirmed) is not bool or self._finished:
            raise AuctionError('invalid or repeated auction finalization')
        self._finished = True
        if not auction_price_confirmed or self._source_close is None: return None
        zero = self._last.cumulative_volume == 0 and self._last.cumulative_amount == 0
        if not self._trade_count and not zero: return None
        reasons = set(self.reasons)
        if self._observed_zero is not None or self._zero_counter_anchor is not None:
            reasons.discard('MISSING_BASELINE')
            # A measured zero proves no executed auction trades precede this
            # anchor. It does not prove coverage before it or erase a real gap.
            if not self._explicit_gap and not self._sequence_gap: reasons.discard('INPUT_GAP')
        else: reasons.add('MISSING_BASELINE')
        inconsistent=self._counter_inconsistent
        if self.unit_contract==QMT_L1_PRECISE_UNITS:
            inconsistent=(self._last.cumulative_volume==0)!=(self._last.cumulative_amount==0)
        if inconsistent: reasons.add('AUCTION_COUNTER_INCONSISTENT')
        volume = amount = None
        if not reasons:
            with localcontext() as context:
                context.prec = 128
                volume = self._last.cumulative_volume
                amount = self._last.cumulative_amount
        self.final_reasons = tuple(sorted(reasons))
        return MinuteBar(symbol=self.symbol,trading_date=self.day,label_ns=self.end_ns,generation=self.generation,
            open=self._source_close.price if not self._trade_count else self._traded_open.price,
            high=self._source_close.price if not self._trade_count else self._traded_high,
            low=self._source_close.price if not self._trade_count else self._traded_low,
            close=self._source_close.price if not self._trade_count else self._traded_close.price,
            volume=volume,amount=amount,quality='PARTIAL' if reasons else 'COMPLETE',committed=False,
            revision=1,unit_contract=self.unit_contract)
