"""Single-window L1 trigger reference; the caller serializes its use.

The caller must validate the source calendar and identity, order fact insertion
before this decision, and persist the separate
one-shot decision. This object alone is not a production scheduler.
"""
from datetime import datetime
from zoneinfo import ZoneInfo

_MINUTE = 60_000_000_000
_NS = 1_000_000_000


class TriggerError(ValueError):
    pass


def _positive(value):
    return type(value) is int and value > 0


class MinuteTrigger:
    def __init__(self, *, end_ns: int):
        if not _positive(end_ns) or end_ns % _MINUTE:
            raise TriggerError('minute end must be a positive aligned timestamp')
        try:
            local = datetime.fromtimestamp(end_ns // _NS, ZoneInfo('Asia/Shanghai'))
        except (ValueError, OSError, OverflowError) as error:
            raise TriggerError('minute end is outside supported range') from error
        label = local.hour * 60 + local.minute
        if not (570 <= label <= 690 or 781 <= label <= 900):
            raise TriggerError('minute end outside trading sessions')
        self.end_ns = end_ns
        self.deadline_ns = end_ns + 3 * _NS
        self._closing = label == 900
        self._done = False

    def on_clock(self, *, now_ns: int):
        """Compatibility observation only; elapsed host time cannot seal."""
        return None

    def on_source_progress(self, *, source_ns: int):
        if not _positive(source_ns):raise TriggerError('source time must be positive')
        if not self._done and source_ns >= self.deadline_ns:
            self._done = True
            return 'CLOSE_TIMEOUT' if self._closing else 'TIMEOUT'
        return None

    def on_fact(self, *, source_ns: int, received_ns=None):
        if not _positive(source_ns):raise TriggerError('source time must be positive')
        if self._done:
            return None
        if source_ns >= self.deadline_ns:
            self._done = True
            return 'CLOSE_TIMEOUT' if self._closing else 'TIMEOUT'
        if not self._closing and self.end_ns <= source_ns < self.end_ns + _MINUTE:
            self._done = True
            return 'NEXT_MINUTE_TICK'
        return None
