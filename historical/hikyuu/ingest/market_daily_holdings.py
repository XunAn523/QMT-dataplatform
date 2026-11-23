"""Fixed holdings for the future market daily job; update only on user request.

This list is separate from historical snapshot contracts, so later holdings
changes do not alter validation or replay of previous backfills.
"""
import re

PREVIOUS_HOLDINGS = (
    '000333.SZ', '000538.SZ', '000651.SZ', '000858.SZ', '002032.SZ', '301551.SZ',
    '600519.SH', '600938.SH', '600941.SH', '601088.SH', '601318.SH',
    '688126.SH', '688449.SH', '688798.SH', '688981.SH',
    '920005.BJ', '920029.BJ', '920086.BJ', '920100.BJ', '920124.BJ', '920128.BJ',
    '920156.BJ', '920161.BJ', '920181.BJ', '920189.BJ', '920220.BJ',
)

HOLDINGS = tuple(sorted((*PREVIOUS_HOLDINGS, '920018.BJ', '920022.BJ', '920037.BJ',
                         '920098.BJ', '920101.BJ')))


def frozen_holdings(value):
    """Return the holdings order of a previously published plan."""
    for approved in (HOLDINGS, PREVIOUS_HOLDINGS):
        if value == list(approved):
            return approved
    raise ValueError('Unrecognized frozen holdings list')


def split_universe(symbols, *, holdings=HOLDINGS):
    """Split the daily universe and explicitly report holdings missing from it."""
    values = list(symbols)
    if any(not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code) for code in values):
        raise ValueError('Invalid daily market symbol')
    if len(values) != len(set(values)):
        raise ValueError('Duplicate daily market symbol')
    holding_set = set(holdings)
    if len(holdings) != len(holding_set) or any(not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', c) for c in holdings):
        raise ValueError('Invalid fixed holdings configuration')
    universe = set(values)
    return dict(holdings=[code for code in holdings if code in universe],
                remaining=sorted(universe - holding_set),
                holdings_missing=[code for code in holdings if code not in universe])
