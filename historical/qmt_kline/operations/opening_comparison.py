"""Backfill-only comparison policy; exported source rows are never changed."""
from datetime import datetime, timedelta
from ..prototypes.backfill.PROTOTYPE_holdings_probe import inspect_activity

STRICT_OPENING_POLICY = 'zero_opening_prefix_intraday_ohlc_v4'

_INTRADAY_OPENINGS = {
    '1m': ('093000', 1),
    '5m': ('093500', 5),
    '15m': ('094500', 15),
    '30m': ('100000', 30),
    '1h': ('103000', 60),
}


def comparison_activity(frame, period):
    original = inspect_activity(frame, period)
    if period != '1m' or len(frame) < 2:
        return original
    first = frame.iloc[0]
    if (str(first['qmt_index']).endswith('093000')
            and first['volume'] == 0 and first['amount'] == 0
            and first['open'] == first['high'] == first['low'] == first['close']
            and frame['qmt_index'].is_monotonic_increasing):
        result = inspect_activity(frame.iloc[1:], period)
        result['comparison_excluded_zero_opening'] = str(first['qmt_index'])
        return result
    return original


def strict_opening_activity(frame, period):
    """Exclude a verified zero-trade opening prefix from OHLC comparison only."""
    original = inspect_activity(frame, period)
    if period not in _INTRADAY_OPENINGS or len(frame) < 2:
        return original
    first = frame.iloc[0]
    indexes = frame['qmt_index'].astype(str)
    opening, minutes = _INTRADAY_OPENINGS[period]
    if (not indexes.iloc[0].endswith(opening) or 'preClose' not in frame or
            not indexes.is_monotonic_increasing or not indexes.is_unique):
        return original
    start = datetime.strptime(indexes.iloc[0], '%Y%m%d%H%M%S')
    for position in range(len(frame)):
        row = frame.iloc[position]
        expected = start + timedelta(minutes=minutes * position)
        # Do not bridge missing minutes, lunch, or a different trading day.
        if (indexes.iloc[position] != expected.strftime('%Y%m%d%H%M%S') or
                expected.strftime('%H%M%S') > '113000'):
            return original
        if row['volume'] == 0 and row['amount'] == 0:
            if not (row['open'] == row['high'] == row['low'] == row['close'] ==
                    row['preClose'] == first['preClose']):
                return original
            continue
        if position == 0 or row['volume'] <= 0 or row['amount'] <= 0:
            return original
        traded = inspect_activity(frame.iloc[position:], period)
        return dict(original, open=traded['open'], high=traded['high'],
                        low=traded['low'], close=traded['close'],
                        comparison_raw_open=original['open'],
                        comparison_raw_high=original['high'],
                        comparison_raw_low=original['low'],
                        comparison_raw_close=original['close'],
                        comparison_open_from=indexes.iloc[position],
                        comparison_zero_prefix_count=position,
                        comparison_policy=STRICT_OPENING_POLICY)
    return original
