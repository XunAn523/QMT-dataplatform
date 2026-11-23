"""Classify observed terminal calendar-end labels without authorizing writes."""
import calendar
from datetime import date, timedelta


def natural_period_end(period, day):
    if not isinstance(day, date):
        raise ValueError('Expected a calendar date')
    if period == '1w':
        return day + timedelta(days=6-day.weekday())
    if period == '1mon':
        month = day.month
    elif period == '1q':
        month = ((day.month-1)//3+1)*3
    elif period == '1hy':
        month = 6 if day.month <= 6 else 12
    elif period == '1y':
        month = 12
    else:
        raise ValueError('Unsupported long period')
    return date(day.year, month, calendar.monthrange(day.year, month)[1])


def classify_label(period, label, as_of):
    """Describe a label relative to a trade date; never validate its data."""
    if not isinstance(label, str) or len(label) != 8 or not label.isascii() or not label.isdigit():
        raise ValueError('Expected compact calendar label')
    label_day = date(int(label[:4]), int(label[4:6]), int(label[6:]))
    if not isinstance(as_of, date):
        raise ValueError('Expected calendar trade date')
    current_end = natural_period_end(period, as_of)
    if label_day != natural_period_end(period, label_day):
        category = 'NON_CALENDAR_END_NEEDS_REVIEW'
    elif label_day == current_end and label_day > as_of:
        category = 'CURRENT_PERIOD_END_AFTER_ASOF_NEEDS_CLIENT_PROOF'
    elif label_day > current_end:
        category = 'LATER_PERIOD_NEEDS_REVIEW'
    elif label_day <= as_of:
        category = 'CALENDAR_END_NOT_AFTER_ASOF'
    else:
        category = 'NEEDS_REVIEW'
    return dict(period=period, source_label=label, as_of=as_of.isoformat(),
                natural_period_end=current_end.isoformat(), classification=category,
                source_values_verified=False, client_readback_verified=False, import_approved=False)
