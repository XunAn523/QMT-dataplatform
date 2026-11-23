"""Confirm a 1m write against the exact retained L1 input snapshot.

This is a synchronous operation for a dedicated persistence worker. It does
not publish WS corrections or implement revision allocation/retry scheduling.
Opening-auction aggregation requires its own longer-lived accumulator.
"""
from realtime.intraday_quote_bars.l1_minute_commit import make_minute_row
from realtime.intraday_quote_bars.l1_wal_minute_build import BuiltWalMinute
from realtime.intraday_quote_bars.rollup import MINUTE_NS, MinuteBar


class WalMinuteCommitError(ValueError):
    pass


class WalMinuteCommitter:
    def __init__(self, wal, writer):
        if (not callable(getattr(wal, 'snapshot', None))
                or not callable(getattr(wal, 'confirm_committed', None))
                or not callable(getattr(writer, 'write', None))
                or not isinstance(getattr(wal, 'source_identity', None), tuple)
                or len(wal.source_identity) != 2):
            raise WalMinuteCommitError('invalid WAL minute components')
        self._wal, self._writer = wal, writer

    def commit_built(self, *, minute: int, built: BuiltWalMinute, written_at_utc_ns: int) -> str:
        if not isinstance(built, BuiltWalMinute) or built.bar is None:
            raise WalMinuteCommitError('a built WAL minute is required')
        return self.commit(minute=minute, bar=built.bar, input_sha256=built.input_sha256,
                           written_at_utc_ns=written_at_utc_ns, midday_snapshot=built.midday_snapshot)

    def commit(self, *, minute: int, bar: MinuteBar, input_sha256: str, written_at_utc_ns: int,
               midday_snapshot: tuple[int, str] | None = None) -> str:
        session, generation = self._wal.source_identity
        if (type(minute) is not int or minute <= 0 or not isinstance(bar, MinuteBar)
                or bar.generation != generation or bar.label_ns != (minute + 1) * MINUTE_NS):
            raise WalMinuteCommitError('minute, bar and source identity mismatch')
        snapshots = [(minute, input_sha256)]
        if midday_snapshot is not None:
            if (not isinstance(midday_snapshot, tuple) or len(midday_snapshot) != 2
                    or midday_snapshot[0] != minute + 1
                    or (bar.label_ns // MINUTE_NS + 8 * 60) % (24 * 60) != 11 * 60 + 30):
                raise WalMinuteCommitError('invalid midday snapshot')
            snapshots.append(midday_snapshot)
        row = make_minute_row(bar, session_id=session, written_at_utc_ns=written_at_utc_ns)
        prepared = []
        try:
            for input_minute, expected_hash in snapshots:
                records, actual_hash = self._wal.snapshot(bar.symbol, input_minute)
                if actual_hash != expected_hash:
                    return 'INPUT_CHANGED'
                if records:
                    prepared.append((input_minute, expected_hash, max(record.sequence for record in records)))
        except Exception:
            return 'WAL_UNCERTAIN'
        if not prepared:
            return 'INPUT_CHANGED'
        try:
            result = self._writer.write(bar, session_id=session, written_at_utc_ns=written_at_utc_ns)
        except Exception:
            return 'UNCERTAIN'
        if result not in {'CONFIRMED', 'UNCERTAIN', 'CONFLICT'}:
            return 'UNCERTAIN'
        if result != 'CONFIRMED':
            return result
        try:
            for input_minute, expected_hash in snapshots:
                if self._wal.snapshot(bar.symbol, input_minute)[1] != expected_hash:
                    return 'INPUT_CHANGED'
        except Exception:
            return 'WAL_CONFIRM_UNCERTAIN'
        for input_minute, expected_hash, last_sequence in prepared:
            try:
                self._wal.confirm_committed(bar.symbol, input_minute, last_sequence=last_sequence,
                    input_sha256=expected_hash, bar_sha256=row['content_sha256'])
            except Exception:
                try:
                    _, latest = self._wal.snapshot(bar.symbol, input_minute)
                    return 'INPUT_CHANGED' if latest != expected_hash else 'WAL_CONFIRM_UNCERTAIN'
                except Exception:
                    return 'WAL_CONFIRM_UNCERTAIN'
        return 'CONFIRMED'
