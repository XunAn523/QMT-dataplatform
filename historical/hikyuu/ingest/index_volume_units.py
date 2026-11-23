"""Historical isolated comparison only; never use for production conversion.

The user explicitly selected unchanged terminal volume for production, daily
updates, historical backfills and future TDX replacement. This module remains
solely to reproduce the earlier no-write diagnostic experiment.
"""

TRIAL_CODES = {'000001.SH', '399001.SZ', '899050.BJ'}


def normalized_index_minute(code, candidates):
    """Encode source volume / 100 in Hikyuu's /1000 client storage units.

    Input candidates encode the unadjusted terminal integer volume * 1000.
    Their encoded volume is divided by 100 exactly, giving the client the
    source volume / 100, without integer-lot rounding. Original source files
    and input rows are not modified.
    """
    if code not in TRIAL_CODES or not candidates:
        raise ValueError('Index identity is outside the provisional trial')
    result = []
    for row in candidates:
        value = row['volume']
        if isinstance(value, bool) or not isinstance(value, int) or value < 0 or value % 1000:
            raise ValueError('Unexpected source-volume encoding')
        result.append(dict(row, volume=value // 100))
    return result
