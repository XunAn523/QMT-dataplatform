"""Read-back-confirmed candidate for a single L1 minute write.

The backend must query one exact identity, preserve distinct content hashes,
and provide bounded calls. This class does not establish exclusive writer
ownership, make ClickHouse durable, or run on the source callback thread.
"""
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
import json
import re
from zoneinfo import ZoneInfo

from realtime.intraday_quote_bars.rollup import MINUTE_NS, MinuteBar, RollupError, _decimal, validate_minute_lineage


class MinuteWriteError(ValueError):
    pass


def _number(value: Decimal, *, positive: bool) -> str:
    try:
        _decimal(value, positive=positive)
    except RollupError as exc:
        raise MinuteWriteError('invalid minute numeric value') from exc
    text = format(value, 'f')
    if '.' in text:
        text = text.rstrip('0').rstrip('.')
    return '0' if text in ('-0', '') else text


def make_minute_row(bar: MinuteBar, *, session_id: str, written_at_utc_ns: int) -> dict:
    if not isinstance(bar, MinuteBar) or not isinstance(bar.symbol, str):
        raise MinuteWriteError('invalid minute')
    match = re.fullmatch(r'([0-9]{6})\.(SH|SZ|BJ)', bar.symbol)
    if (match is None or not isinstance(session_id, str) or not session_id
            or session_id != session_id.strip() or len(session_id) > 128
            or type(bar.label_ns) is not int or not 0 < bar.label_ns < 2**64 or bar.label_ns % MINUTE_NS
            or type(bar.generation) is not int or not 0 < bar.generation < 2**64
            or type(bar.revision) is not int or not 0 < bar.revision < 2**64
            or type(written_at_utc_ns) is not int or not 0 < written_at_utc_ns < 2**64
            or bar.committed is not False):
        raise MinuteWriteError('invalid minute identity')
    try:
        label_date = datetime.fromtimestamp(bar.label_ns // 1_000_000_000,
                                            ZoneInfo('Asia/Shanghai')).date().isoformat()
    except (ValueError, OverflowError, OSError) as exc:
        raise MinuteWriteError('invalid minute time') from exc
    if (label_date != bar.trading_date or bar.quality not in {'COMPLETE', 'PARTIAL', 'GAP'}
            or not isinstance(bar.unit_contract, str) or not bar.unit_contract.strip()
            or len(bar.unit_contract) > 128):
        raise MinuteWriteError('invalid minute quality or lineage')
    try:
        validate_minute_lineage(bar)
    except RollupError as error:
        raise MinuteWriteError(str(error)) from error
    prices = [_number(x, positive=True) for x in (bar.open, bar.high, bar.low, bar.close)]
    if bar.high < max(bar.open, bar.low, bar.close) or bar.low > min(bar.open, bar.high, bar.close):
        raise MinuteWriteError('inconsistent minute OHLC')
    amount = None if bar.amount is None else _number(bar.amount, positive=False)
    volume = None if bar.volume is None else _number(bar.volume, positive=False)
    if (bar.quality == 'COMPLETE' and
            (amount is None or volume is None or bar.unit_contract.strip().upper() == 'UNVERIFIED')):
        raise MinuteWriteError('complete minute lacks verified quantities')
    row = dict(trading_date=bar.trading_date, market=match.group(2), code=match.group(1),
               symbol=bar.symbol, period_minutes=1, label_ns=bar.label_ns,
               source_session_id=session_id, generation=bar.generation, revision=bar.revision,
               open=prices[0], high=prices[1], low=prices[2], close=prices[3],
               amount=amount, volume=volume, quality=bar.quality, unit_contract=bar.unit_contract,
               source=bar.source, quality_scope=bar.quality_scope, child_labels=[], child_revisions=[])
    encoded = json.dumps(row, sort_keys=True, separators=(',', ':'), ensure_ascii=True).encode()
    row['content_sha256'] = sha256(encoded).hexdigest()
    row['written_at_utc_ns'] = written_at_utc_ns
    return row


_KEYS = ('trading_date', 'symbol', 'period_minutes', 'label_ns',
         'source_session_id', 'generation', 'revision')


class MinuteCommitter:
    def __init__(self, backend, *, fence):
        if not callable(getattr(backend, 'read_hashes', None)) or not callable(getattr(backend, 'insert_minute', None)):
            raise MinuteWriteError('invalid minute backend')
        if not callable(getattr(fence, 'hold', None)):
            raise MinuteWriteError('minute writer fence is required')
        self._backend, self._fence = backend, fence

    def _read(self, key):
        values = self._backend.read_hashes(key)
        if (not isinstance(values, (tuple, list)) or len(values) > 2
                or any(not isinstance(v, str) or not re.fullmatch(r'[0-9a-f]{64}', v) for v in values)):
            raise MinuteWriteError('invalid or unbounded committed hash result')
        return set(values)

    def write(self, bar: MinuteBar, *, session_id: str, written_at_utc_ns: int) -> str:
        row = make_minute_row(bar, session_id=session_id, written_at_utc_ns=written_at_utc_ns)
        key = {name: row[name] for name in _KEYS}
        desired = row['content_sha256']
        try:
            with self._fence.hold():
                hashes = self._read(key)
                if hashes:
                    return 'CONFIRMED' if hashes == {desired} else 'CONFLICT'
                if self._backend.insert_minute(row) is not True:
                    return 'UNCERTAIN'
                hashes = self._read(key)
                if not hashes:
                    return 'UNCERTAIN'
                return 'CONFIRMED' if hashes == {desired} else 'CONFLICT'
        except Exception:
            return 'UNCERTAIN'
