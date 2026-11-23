"""Versioned exchange-session buckets for realtime bars."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Mapping
from zoneinfo import ZoneInfo


class TradingCalendarError(ValueError):
    """A calendar definition or event time cannot form an approved bar bucket."""


TRADING_CALENDAR_MANIFEST_VERSION = "realtime_trading_calendar_manifest.v1"


@dataclass(frozen=True)
class SessionWindow:
    name: str
    start: time
    end: time

    def __post_init__(self) -> None:
        if not self.name or self.end <= self.start:
            raise TradingCalendarError("session window must have a name and increasing times")


@dataclass(frozen=True)
class TradingBucket:
    start_ns: int
    end_ns: int
    trading_date: str
    session_name: str
    calendar_revision: str


class TradingSessionCalendar:
    """Auditable local-market sessions plus an explicit closed-date set."""

    def __init__(
        self,
        *,
        timezone_name: str,
        sessions: tuple[SessionWindow, ...],
        closed_dates: frozenset[date],
        revision: str,
        valid_from: date | None = None,
        valid_through: date | None = None,
        approval_ref: str | None = None,
        manifest_sha256: str | None = None,
        opening_auction_start: time | None = None,
    ) -> None:
        if not sessions or not revision:
            raise TradingCalendarError("calendar sessions and revision are required")
        if (valid_from is None) != (valid_through is None):
            raise TradingCalendarError("calendar coverage requires both boundary dates")
        if valid_from is not None and valid_through is not None and valid_through < valid_from:
            raise TradingCalendarError("calendar coverage dates are reversed")
        if (approval_ref is None) != (manifest_sha256 is None):
            raise TradingCalendarError(
                "calendar production approval and manifest hash must be supplied together"
            )
        self._timezone = ZoneInfo(timezone_name)
        self._sessions = sessions
        self._closed_dates = closed_dates
        self.revision = revision
        self.valid_from = valid_from
        self.valid_through = valid_through
        self.approval_ref = approval_ref
        self.manifest_sha256 = manifest_sha256
        self._opening_auction_start = opening_auction_start

    @property
    def approved_for_production(self) -> bool:
        return (
            self.valid_from is not None
            and self.valid_through is not None
            and self.approval_ref is not None
            and self.manifest_sha256 is not None
        )

    def bucket(self, *, event_time_ns: int, period_seconds: int) -> TradingBucket | None:
        if event_time_ns < 0 or period_seconds <= 0:
            raise TradingCalendarError("event time and period must be positive bounds")
        event_utc = datetime.fromtimestamp(event_time_ns / 1_000_000_000, tz=UTC)
        event_local = event_utc.astimezone(self._timezone)
        trading_date = event_local.date()
        if self.valid_from is not None and self.valid_through is not None and not (
            self.valid_from <= trading_date <= self.valid_through
        ):
            raise TradingCalendarError("event date is outside approved calendar coverage")
        if trading_date.weekday() >= 5 or trading_date in self._closed_dates:
            return None
        first_session = self._sessions[0]
        if self._opening_auction_start is not None and period_seconds == 60:
            auction_start_local = datetime.combine(
                trading_date, self._opening_auction_start, self._timezone
            )
            auction_end_local = datetime.combine(
                trading_date, first_session.start, self._timezone
            )
            auction_start_ns = _datetime_ns(auction_start_local.astimezone(UTC))
            auction_end_ns = _datetime_ns(auction_end_local.astimezone(UTC))
            if auction_start_ns <= event_time_ns <= auction_end_ns:
                return TradingBucket(
                    start_ns=auction_start_ns,
                    end_ns=auction_end_ns,
                    trading_date=trading_date.isoformat(),
                    session_name="opening_auction",
                    calendar_revision=self.revision,
                )
        for session in self._sessions:
            start_local = datetime.combine(trading_date, session.start, self._timezone)
            end_local = datetime.combine(trading_date, session.end, self._timezone)
            start_ns = _datetime_ns(start_local.astimezone(UTC))
            end_ns = _datetime_ns(end_local.astimezone(UTC))
            if not start_ns <= event_time_ns <= end_ns:
                continue
            duration_ns = period_seconds * 1_000_000_000
            elapsed_ns = event_time_ns - start_ns
            bucket_index = 0 if elapsed_ns == 0 else (elapsed_ns - 1) // duration_ns
            bucket_start = start_ns + bucket_index * duration_ns
            bucket_end = bucket_start + duration_ns
            if bucket_end > end_ns:
                raise TradingCalendarError(
                    "bar period does not divide the approved trading session"
                )
            return TradingBucket(
                start_ns=bucket_start,
                end_ns=bucket_end,
                trading_date=trading_date.isoformat(),
                session_name=session.name,
                calendar_revision=self.revision,
            )
        return None

    def rollup_bucket(
        self, *, minute_bucket: TradingBucket, period_seconds: int
    ) -> TradingBucket:
        """Map one completed-label minute into its session-aligned parent bucket."""
        if period_seconds <= 60 or period_seconds % 60:
            raise TradingCalendarError("rollup period must be a whole number of minutes")
        trading_date = date.fromisoformat(minute_bucket.trading_date)
        session = next(
            (
                candidate
                for candidate in self._sessions
                if candidate.name == minute_bucket.session_name
            ),
            self._sessions[0] if minute_bucket.session_name == "opening_auction" else None,
        )
        if session is None:
            raise TradingCalendarError("minute bucket session is not in the calendar")
        start_local = datetime.combine(trading_date, session.start, self._timezone)
        end_local = datetime.combine(trading_date, session.end, self._timezone)
        session_start_ns = _datetime_ns(start_local.astimezone(UTC))
        session_end_ns = _datetime_ns(end_local.astimezone(UTC))
        duration_ns = period_seconds * 1_000_000_000
        elapsed_end_ns = max(0, minute_bucket.end_ns - session_start_ns)
        bucket_index = 0 if elapsed_end_ns == 0 else (elapsed_end_ns - 1) // duration_ns
        bucket_start = session_start_ns + bucket_index * duration_ns
        bucket_end = bucket_start + duration_ns
        if bucket_end > session_end_ns:
            raise TradingCalendarError(
                "bar period does not divide the approved trading session"
            )
        return TradingBucket(
            start_ns=bucket_start,
            end_ns=bucket_end,
            trading_date=minute_bucket.trading_date,
            session_name=session.name,
            calendar_revision=self.revision,
        )


def china_a_share_calendar(
    *,
    closed_dates: frozenset[date] = frozenset(),
    revision: str = "cn-a-session-template-v1",
) -> TradingSessionCalendar:
    """Return the A-share day-session template; production must supply holiday dates."""
    return TradingSessionCalendar(
        timezone_name="Asia/Shanghai",
        sessions=(
            SessionWindow("continuous_am", time(9, 30), time(11, 30)),
            SessionWindow("continuous_pm", time(13, 0), time(15, 0)),
        ),
        closed_dates=closed_dates,
        revision=revision,
        opening_auction_start=time(9, 25),
    )


def load_trading_calendar_manifest(
    path: Path,
    *,
    expected_market_key: str,
    expected_manifest_sha256: str,
) -> TradingSessionCalendar:
    """Load one strictly pinned, finite calendar publication for production."""
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise TradingCalendarError("trading calendar manifest cannot be read") from error
    if not isinstance(document, dict) or set(document) != {
        "version",
        "market_key",
        "timezone_name",
        "revision",
        "valid_from",
        "valid_through",
        "sessions",
        "closed_dates",
        "approval_ref",
        "manifest_sha256",
    }:
        raise TradingCalendarError("trading calendar manifest field set is invalid")
    checksum = document.pop("manifest_sha256")
    calculated = hashlib.sha256(_canonical_bytes(document)).hexdigest()
    if (
        not _is_sha256(checksum)
        or not _is_sha256(expected_manifest_sha256)
        or checksum != calculated
        or checksum != expected_manifest_sha256.lower()
    ):
        raise TradingCalendarError("trading calendar manifest SHA-256 does not match")
    if document["version"] != TRADING_CALENDAR_MANIFEST_VERSION:
        raise TradingCalendarError("trading calendar manifest version is unsupported")
    if document["market_key"] != expected_market_key:
        raise TradingCalendarError("trading calendar market key does not match")
    try:
        valid_from = date.fromisoformat(_required_text(document, "valid_from"))
        valid_through = date.fromisoformat(_required_text(document, "valid_through"))
        sessions = _manifest_sessions(document["sessions"])
        closed_dates = _manifest_closed_dates(document["closed_dates"])
        calendar = TradingSessionCalendar(
            timezone_name=_required_text(document, "timezone_name"),
            sessions=sessions,
            closed_dates=closed_dates,
            revision=_required_text(document, "revision"),
            valid_from=valid_from,
            valid_through=valid_through,
            approval_ref=_required_text(document, "approval_ref"),
            manifest_sha256=checksum,
            opening_auction_start=time(9, 25),
        )
    except (TypeError, ValueError) as error:
        if isinstance(error, TradingCalendarError):
            raise
        raise TradingCalendarError("trading calendar manifest values are invalid") from error
    if any(value < valid_from or value > valid_through for value in closed_dates):
        raise TradingCalendarError("closed date is outside calendar coverage")
    return calendar


def _manifest_sessions(value: object) -> tuple[SessionWindow, ...]:
    if not isinstance(value, list) or not value:
        raise TradingCalendarError("calendar manifest sessions must be non-empty")
    sessions: list[SessionWindow] = []
    names: set[str] = set()
    for entry in value:
        if not isinstance(entry, Mapping) or set(entry) != {"name", "start", "end"}:
            raise TradingCalendarError("calendar manifest session is malformed")
        name = _required_text(entry, "name")
        if name in names:
            raise TradingCalendarError("calendar manifest session names must be unique")
        names.add(name)
        sessions.append(
            SessionWindow(
                name=name,
                start=_parse_minute(_required_text(entry, "start")),
                end=_parse_minute(_required_text(entry, "end")),
            )
        )
    ordered = sorted(sessions, key=lambda item: item.start)
    if any(left.end > right.start for left, right in zip(ordered, ordered[1:])):
        raise TradingCalendarError("calendar manifest sessions overlap")
    return tuple(ordered)


def _manifest_closed_dates(value: object) -> frozenset[date]:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise TradingCalendarError("calendar manifest closed_dates must be date text")
    parsed = tuple(date.fromisoformat(item) for item in value)
    if len(parsed) != len(set(parsed)):
        raise TradingCalendarError("calendar manifest closed_dates contain duplicates")
    return frozenset(parsed)


def _required_text(document: Mapping[str, object], key: str) -> str:
    value = document.get(key)
    if not isinstance(value, str) or not value:
        raise TradingCalendarError(f"calendar manifest {key} must be non-empty text")
    return value


def _parse_minute(value: str) -> time:
    if len(value) != 5 or value[2] != ":":
        raise TradingCalendarError("calendar session time must use HH:MM")
    parsed = time.fromisoformat(value)
    if parsed.second or parsed.microsecond:
        raise TradingCalendarError("calendar session time must have minute precision")
    return parsed


def _canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def _is_sha256(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value.lower())
    )


def _datetime_ns(value: datetime) -> int:
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    delta = value - epoch
    return (
        delta.days * 86_400_000_000_000
        + delta.seconds * 1_000_000_000
        + delta.microseconds * 1_000
    )


__all__ = [
    "SessionWindow",
    "TradingBucket",
    "TradingCalendarError",
    "TradingSessionCalendar",
    "TRADING_CALENDAR_MANIFEST_VERSION",
    "china_a_share_calendar",
    "load_trading_calendar_manifest",
]
