"""Select verified committed 1m children for one due higher-period window.

The backend must return exact, hash-verified rows from the dedicated realtime
table. This component does not establish writer exclusivity or vendor units.
"""
from datetime import datetime
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

from realtime.intraday_quote_bars.rollup import MINUTE_NS, PERIODS, MinuteBar, RollupError, build_rollup


class HistoryUnavailable(RuntimeError):
    def __init__(self, message, *, code='HISTORY_INVALID'):
        super().__init__(message)
        self.code = code


def history_labels(period, current):
    start = current.label_ns - period * MINUTE_NS
    local = datetime.fromtimestamp(start // 1_000_000_000, ZoneInfo('Asia/Shanghai'))
    labels = tuple(start + i * MINUTE_NS for i in range(1, period))
    return ((start,) + labels) if (local.hour, local.minute) == (9, 30) else labels


class CommittedHistory:
    def __init__(self, backend, *, session_id: str):
        if not callable(getattr(backend, 'read_versions', None)) or not isinstance(session_id, str) or not session_id:
            raise HistoryUnavailable('invalid history backend or session')
        self._backend, self._session = backend, session_id

    def __call__(self, *, period: int, current: MinuteBar) -> tuple[MinuteBar, ...]:
        if type(period) is not int or period not in PERIODS or not isinstance(current, MinuteBar):
            raise HistoryUnavailable('invalid history window')
        start = current.label_ns - period * MINUTE_NS
        try:
            start_local = datetime.fromtimestamp(start // 1_000_000_000, ZoneInfo('Asia/Shanghai'))
        except (ValueError, OverflowError, OSError) as exc:
            raise HistoryUnavailable('invalid history time') from exc
        auction = (start_local.hour, start_local.minute) == (9, 30)
        labels = tuple(start + i * MINUTE_NS for i in range(1, period))
        if auction:
            labels = (start,) + labels
        key = dict(trading_date=current.trading_date, symbol=current.symbol,
                   source_session_id=self._session, generation=current.generation)
        try:
            rows = self._backend.read_versions(key, labels)
        except Exception as exc:
            raise HistoryUnavailable('history read failed', code='HISTORY_READ_FAILED') from exc
        if not isinstance(rows, (list, tuple)) or len(rows) > len(labels) * 3:
            raise HistoryUnavailable('unbounded or invalid history response')
        grouped = {label: [] for label in labels}
        for row in rows:
            if not isinstance(row, dict) or row.get('label_ns') not in grouped:
                raise HistoryUnavailable('unexpected history row')
            if any(row.get(name) != value for name, value in key.items()) or row.get('period_minutes') != 1:
                raise HistoryUnavailable('history identity mismatch')
            if type(row.get('revision')) is not int or row['revision'] <= 0:
                raise HistoryUnavailable('invalid history revision')
            grouped[row['label_ns']].append(row)
        minutes = []
        for label in labels:
            candidates = grouped[label]
            if not candidates:
                raise HistoryUnavailable('missing committed minute', code='HISTORY_MISSING_COMMITTED_MINUTE')
            latest_revision = max(row['revision'] for row in candidates)
            latest = [row for row in candidates if row['revision'] == latest_revision]
            hashes = {row.get('content_sha256') for row in latest}
            if (len(hashes) != 1 or any(not isinstance(item, str) or len(item) != 64 for item in hashes)):
                raise HistoryUnavailable('conflicting committed minute versions', code='HISTORY_CONFLICT')
            row = latest[0]
            try:
                minutes.append(MinuteBar(
                    symbol=row['symbol'], trading_date=row['trading_date'], label_ns=row['label_ns'],
                    generation=row['generation'], revision=row['revision'], committed=True,
                    open=Decimal(row['open']), high=Decimal(row['high']), low=Decimal(row['low']),
                    close=Decimal(row['close']),
                    amount=None if row['amount'] is None else Decimal(row['amount']),
                    volume=None if row['volume'] is None else Decimal(row['volume']),
                    quality=row['quality'], unit_contract=row['unit_contract'],
                    source=row['source'], quality_scope=row['quality_scope'],
                ))
            except (KeyError, TypeError, ValueError, InvalidOperation) as exc:
                raise HistoryUnavailable('invalid committed minute') from exc
        try:
            if any(item.unit_contract.strip().upper() == 'UNVERIFIED' for item in minutes):
                raise HistoryUnavailable('history units unverified', code='HISTORY_UNIT_UNVERIFIED')
            if any(item.quality != 'COMPLETE' for item in minutes):
                raise HistoryUnavailable('history minute partial', code='HISTORY_PARTIAL')
            build_rollup(start_ns=start, period_minutes=period, history=tuple(minutes),
                         current=current, include_opening_auction=auction)
        except RollupError as exc:
            raise HistoryUnavailable('unusable committed minute window', code='HISTORY_PARTIAL_OR_LINEAGE') from exc
        return tuple(minutes)
