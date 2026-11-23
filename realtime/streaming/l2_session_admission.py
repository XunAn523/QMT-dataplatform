"""L2 source-time-only business windows, independent of the host clock.

The owning session has an explicit trading date. Only the L2 event timestamp
is checked against that date and its approved sessions. Processing timestamps
are accepted as an ignored compatibility argument, never as a data filter.
"""
from dataclasses import dataclass
from datetime import date, datetime, time, timezone
from zoneinfo import ZoneInfo

from realtime.streaming.trading_calendar import TradingCalendarError, TradingSessionCalendar

_ZONE = ZoneInfo("Asia/Shanghai")
_NS = 1_000_000_000
SOURCE_TIME_POLICY = 'l2-source-time-only.v1'
ADMISSION_REASONS = ('AM_ACCEPTED', 'AM_TAIL_ACCEPTED', 'PM_ACCEPTED',
    'AM_CLOCK_LEAD_ACCEPTED', 'PM_CLOCK_LEAD_ACCEPTED',
    'AM_DEADLINE_EXCEEDED', 'PM_DEADLINE_EXCEEDED', 'PLANNED_NONTRADING',
    'SOURCE_TIME_IN_FUTURE', 'WRONG_TRADING_DAY', 'INVALID_TIMESTAMP',
    'LEGACY_ACCEPTED', 'LEGACY_POLICY_REJECTED', 'POLICY_ERROR', 'SESSION_CLOSED')


@dataclass(frozen=True, slots=True)
class AdmissionDecision:
    accepted: bool
    reason: str

    @property
    def planned_exclusion(self):
        return self.reason in ('PLANNED_NONTRADING','SESSION_CLOSED')


_DECISIONS = {reason: AdmissionDecision(reason in ('AM_ACCEPTED', 'AM_TAIL_ACCEPTED',
    'PM_ACCEPTED', 'AM_CLOCK_LEAD_ACCEPTED', 'PM_CLOCK_LEAD_ACCEPTED',
    'LEGACY_ACCEPTED'), reason) for reason in ADMISSION_REASONS}


class AdmissionError(ValueError):
    pass


def _seconds(hour: int, minute: int, second: int = 0) -> int:
    return (hour * 3600 + minute * 60 + second) * _NS


def _local(value: int):
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise AdmissionError("timestamp must be a positive integer nanosecond value")
    try:
        moment = datetime.fromtimestamp(value // _NS, timezone.utc).astimezone(_ZONE)
    except (OverflowError, OSError, ValueError) as error:
        raise AdmissionError("timestamp is outside supported range") from error
    day_ns = _seconds(moment.hour, moment.minute, moment.second) + value % _NS
    return moment.date(), day_ns


class L2SessionAdmission:
    time_comparison = 'L2_SOURCE_TIMESTAMPS_ONLY'
    policy_revision = SOURCE_TIME_POLICY

    def __init__(self, *, day: date, calendar: TradingSessionCalendar):
        if type(day) is not date or not isinstance(calendar, TradingSessionCalendar):
            raise AdmissionError("trading date and calendar are required")
        if not calendar.approved_for_production or calendar._timezone != _ZONE:
            raise AdmissionError("a production-approved Shanghai calendar is required")
        probe = int(datetime.combine(day, time(9, 31), _ZONE).timestamp()) * _NS
        try:
            bucket = calendar.bucket(event_time_ns=probe, period_seconds=60)
        except TradingCalendarError as error:
            raise AdmissionError("date is outside approved calendar coverage") from error
        if bucket is None or bucket.trading_date != day.isoformat():
            raise AdmissionError("day is closed or absent from approved sessions")
        self._day = day

    def accept(self, *, source_time_ns: int, processing_time_ns=None) -> bool:
        decision = self.classify(source_time_ns=source_time_ns)
        if decision.reason in ('INVALID_TIMESTAMP', 'WRONG_TRADING_DAY'):
            raise AdmissionError(decision.reason)
        return decision.accepted

    def classify(self, *, source_time_ns: int, processing_time_ns=None) -> AdmissionDecision:
        try:
            source_day, source_ns = _local(source_time_ns)
        except AdmissionError:
            return _DECISIONS['INVALID_TIMESTAMP']
        if source_day != self._day:
            return _DECISIONS['WRONG_TRADING_DAY']
        morning = _seconds(9, 30) <= source_ns <= _seconds(11, 30)
        afternoon = _seconds(13, 0) <= source_ns < _seconds(14, 57)
        if morning:
            return _DECISIONS['AM_ACCEPTED']
        if afternoon:
            return _DECISIONS['PM_ACCEPTED']
        return _DECISIONS['PLANNED_NONTRADING']
