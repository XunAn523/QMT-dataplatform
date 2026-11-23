"""Bounded incremental 09:30 L1 auction bar; not wired into production."""
from datetime import date, datetime, time
from decimal import Decimal, localcontext
from zoneinfo import ZoneInfo

from realtime.intraday_quote_bars.rollup import MinuteBar, RollupError, _decimal
from realtime.intraday_quote_bars.snapshot_minute import MinuteError, MinuteFact, _validate_fact


class AuctionError(ValueError):
    pass


class OpeningAuction:
    def __init__(self, *, symbol, generation, trading_date, start_ns, end_ns, unit_contract,
                 baseline_volume, baseline_amount, coverage_complete):
        try:
            day = date.fromisoformat(trading_date)
            zone = ZoneInfo('Asia/Shanghai')
            approved_end = int(datetime.combine(day, time(9, 30), zone).timestamp()) * 10**9
            earliest_start = int(datetime.combine(day, time(9, 15), zone).timestamp()) * 10**9
            if (not isinstance(symbol, str) or not symbol or symbol.strip() != symbol or len(symbol) > 32
                    or type(generation) is not int or generation <= 0 or type(start_ns) is not int
                    or type(end_ns) is not int or not earliest_start <= start_ns < end_ns == approved_end
                    or not isinstance(unit_contract, str) or not unit_contract.strip()
                    or not isinstance(coverage_complete, bool)):
                raise AuctionError('invalid auction identity or window')
            if (baseline_volume is None) != (baseline_amount is None):
                raise AuctionError('baseline must contain both volume and amount')
            if baseline_volume is not None:
                _decimal(baseline_volume, positive=False)
                _decimal(baseline_amount, positive=False)
        except (TypeError, ValueError, OverflowError, OSError, RollupError) as error:
            raise AuctionError('invalid auction configuration') from error
        self.symbol, self.generation, self.day = symbol, generation, trading_date
        self.start_ns, self.end_ns, self.unit_contract = start_ns, end_ns, unit_contract
        self.baseline_volume, self.baseline_amount = baseline_volume, baseline_amount
        self.reasons = set()
        if not coverage_complete: self.reasons.add('INPUT_GAP')
        if unit_contract.strip().upper() == 'UNVERIFIED': self.reasons.add('UNIT_UNVERIFIED')
        if baseline_volume is None: self.reasons.add('MISSING_BASELINE')
        self._last = None
        self._first = None
        self._source_open = None
        self._source_close = None
        self._high = None
        self._low = None
        self._finished = False
        self._event_count = 0

    def mark_gap(self):
        if self._finished:
            raise AuctionError('auction is already finalized')
        self.reasons.add('INPUT_GAP')

    def accept(self, fact):
        if self._finished:
            raise AuctionError('auction is already finalized')
        try:
            _validate_fact(fact, self.symbol)
        except (MinuteError, RollupError, AttributeError, TypeError) as error:
            raise AuctionError('invalid auction fact') from error
        if fact.generation != self.generation or not self.start_ns <= fact.event_time_ns < self.end_ns:
            raise AuctionError('fact outside auction generation or window')
        if self._last is not None:
            if fact.sequence == self._last.sequence:
                if fact == self._last: return False
                raise AuctionError('conflicting auction identity')
            if fact.sequence < self._last.sequence:
                raise AuctionError('out-of-order auction sequence')
            if fact.sequence > self._last.sequence + 1:
                self.reasons.add('INPUT_GAP')
            if fact.event_time_ns < self._last.event_time_ns:
                self.reasons.add('SOURCE_TIME_REORDERED')
            if (fact.cumulative_volume < self._last.cumulative_volume
                    or fact.cumulative_amount < self._last.cumulative_amount):
                self.reasons.add('CUMULATIVE_REGRESSION')
        if self._first is None:
            self._first = fact
        identity = (fact.event_time_ns, fact.sequence)
        if self._source_open is None or identity < (self._source_open.event_time_ns, self._source_open.sequence):
            self._source_open = fact
        if self._source_close is None or identity > (self._source_close.event_time_ns, self._source_close.sequence):
            self._source_close = fact
        if self.baseline_volume is not None and (fact.cumulative_volume < self.baseline_volume
                                                  or fact.cumulative_amount < self.baseline_amount):
            self.reasons.add('CUMULATIVE_REGRESSION')
        self._high = fact.price if self._high is None else max(self._high, fact.price)
        self._low = fact.price if self._low is None else min(self._low, fact.price)
        self._last = fact
        self._event_count += 1
        return True

    @staticmethod
    def _fact_document(fact):
        if fact is None:
            return None
        return dict(symbol=fact.symbol, event_id=fact.event_id, event_time_ns=fact.event_time_ns,
                    sequence=fact.sequence, generation=fact.generation, price=str(fact.price),
                    cumulative_volume=str(fact.cumulative_volume), cumulative_amount=str(fact.cumulative_amount))

    def checkpoint(self):
        """Return a bounded summary, not the original auction event stream."""
        if self._finished:
            raise AuctionError('finalized auction cannot be checkpointed')
        return dict(schema='l1-auction-state.v1', symbol=self.symbol, generation=self.generation,
                    trading_date=self.day, start_ns=self.start_ns, end_ns=self.end_ns,
                    unit_contract=self.unit_contract,
                    baseline_volume=None if self.baseline_volume is None else str(self.baseline_volume),
                    baseline_amount=None if self.baseline_amount is None else str(self.baseline_amount),
                    reasons=sorted(self.reasons), event_count=self._event_count,
                    first=self._fact_document(self._first), last=self._fact_document(self._last),
                    source_open=self._fact_document(self._source_open), source_close=self._fact_document(self._source_close),
                    high=None if self._high is None else str(self._high), low=None if self._low is None else str(self._low))

    @classmethod
    def from_checkpoint(cls, document):
        if isinstance(document, dict) and document.get('schema') in (
                'l1-auction-observed-state.v1','l1-auction-observed-state.v2','l1-auction-observed-state.v3'):
            from realtime.intraday_quote_bars.qmt_observed_auction import ObservedOpeningAuction
            return ObservedOpeningAuction.from_checkpoint(document)
        keys = {'schema', 'symbol', 'generation', 'trading_date', 'start_ns', 'end_ns', 'unit_contract',
                'baseline_volume', 'baseline_amount', 'reasons', 'event_count', 'first', 'last',
                'source_open', 'source_close', 'high', 'low'}
        if not isinstance(document, dict) or set(document) != keys or document['schema'] != 'l1-auction-state.v1':
            raise AuctionError('invalid auction checkpoint schema')
        reasons = document['reasons']
        allowed = {'INPUT_GAP', 'UNIT_UNVERIFIED', 'MISSING_BASELINE', 'SOURCE_TIME_REORDERED', 'CUMULATIVE_REGRESSION'}
        if (not isinstance(reasons, list) or any(not isinstance(r, str) or r not in allowed for r in reasons)
                or len(set(reasons)) != len(reasons)
                or type(document['event_count']) is not int or document['event_count'] < 0):
            raise AuctionError('invalid auction checkpoint quality')
        try:
            def parse_decimal(value):
                if not isinstance(value, str) or not value or len(value) > 128:
                    raise AuctionError('invalid auction checkpoint decimal')
                return Decimal(value)
            baseline_volume = None if document['baseline_volume'] is None else parse_decimal(document['baseline_volume'])
            baseline_amount = None if document['baseline_amount'] is None else parse_decimal(document['baseline_amount'])
            restored = cls(symbol=document['symbol'], generation=document['generation'], trading_date=document['trading_date'],
                start_ns=document['start_ns'], end_ns=document['end_ns'], unit_contract=document['unit_contract'],
                baseline_volume=baseline_volume, baseline_amount=baseline_amount, coverage_complete='INPUT_GAP' not in reasons)
            if not restored.reasons.issubset(reasons):
                raise AuctionError('auction checkpoint erased required quality reasons')
            def parse_fact(value):
                fields = {'symbol', 'event_id', 'event_time_ns', 'sequence', 'generation', 'price',
                          'cumulative_volume', 'cumulative_amount'}
                if value is None:
                    return None
                if not isinstance(value, dict) or set(value) != fields:
                    raise AuctionError('invalid auction checkpoint fact')
                item = MinuteFact(**{**value, 'price': parse_decimal(value['price']),
                    'cumulative_volume': parse_decimal(value['cumulative_volume']),
                    'cumulative_amount': parse_decimal(value['cumulative_amount'])})
                _validate_fact(item, restored.symbol)
                if item.generation != restored.generation or not restored.start_ns <= item.event_time_ns < restored.end_ns:
                    raise AuctionError('auction checkpoint fact outside window')
                return item
            first, last, source_open, source_close = (parse_fact(document[name]) for name in
                                                       ('first', 'last', 'source_open', 'source_close'))
            count = document['event_count']
            if count == 0:
                if any(x is not None for x in (first, last, source_open, source_close, document['high'], document['low'])):
                    raise AuctionError('empty auction checkpoint has facts')
            else:
                if any(x is None for x in (first, last, source_open, source_close, document['high'], document['low'])):
                    raise AuctionError('auction checkpoint summary incomplete')
                high, low = parse_decimal(document['high']), parse_decimal(document['low'])
                _decimal(high, positive=True); _decimal(low, positive=True)
                saved = (first, last, source_open, source_close)
                if (first.sequence > last.sequence or any(not first.sequence <= item.sequence <= last.sequence for item in saved)
                        or (source_open.event_time_ns, source_open.sequence) != min((item.event_time_ns, item.sequence) for item in saved)
                        or (source_close.event_time_ns, source_close.sequence) != max((item.event_time_ns, item.sequence) for item in saved)
                        or count > last.sequence - first.sequence + 1
                        or (count < last.sequence - first.sequence + 1 and 'INPUT_GAP' not in reasons)
                        or high < max(item.price for item in saved) or low > min(item.price for item in saved)
                        or low > high or (count == 1 and (any(item != first for item in saved) or high != low))):
                    raise AuctionError('auction checkpoint summary inconsistent')
                restored._high, restored._low = high, low
            restored._first, restored._last = first, last
            restored._source_open, restored._source_close = source_open, source_close
            restored._event_count, restored.reasons = count, set(reasons)
            return restored
        except (KeyError, TypeError, ValueError, ArithmeticError, MinuteError, RollupError) as error:
            raise AuctionError('invalid auction checkpoint') from error

    def finish(self, *, auction_price_confirmed):
        if not isinstance(auction_price_confirmed, bool) or self._finished:
            raise AuctionError('invalid or repeated auction finalization')
        self._finished = True
        if self._last is None or not auction_price_confirmed:
            return None
        if self.baseline_volume is not None and (self._last.cumulative_volume < self.baseline_volume
                                                  or self._last.cumulative_amount < self.baseline_amount):
            self.reasons.add('CUMULATIVE_REGRESSION')
        volume = amount = None
        if not self.reasons:
            with localcontext() as context:
                context.prec = 128
                volume = self._last.cumulative_volume - self.baseline_volume
                amount = self._last.cumulative_amount - self.baseline_amount
        return MinuteBar(symbol=self.symbol, trading_date=self.day, label_ns=self.end_ns,
                         generation=self.generation, open=self._source_open.price, high=self._high, low=self._low,
                         close=self._source_close.price, volume=volume, amount=amount,
                         quality='PARTIAL' if self.reasons else 'COMPLETE', committed=False,
                         revision=1, unit_contract=self.unit_contract)
