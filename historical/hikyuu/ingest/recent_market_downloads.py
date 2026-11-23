"""Gate each recent source period on its own required terminal downloads."""


DEPENDENCIES = {
    'min_k': ('1m',),
    'min5_k': ('5m',),
    'min15_k': ('1m', '5m'),
    'min30_k': ('1m', '5m'),
    'min60_k': ('1h',),
    'hour2_k': ('1h',),
    'day_k': ('1d',),
}


def available(report, table):
    if table not in DEPENDENCIES:
        raise ValueError('Unexpected recent source table')
    items = report.get('downloads')
    if not isinstance(items, list) or len(items) != 4 or any(not isinstance(item, dict) for item in items):
        return False
    by_period = {item.get('period'):item.get('status') for item in items}
    if len(by_period) != 4 or set(by_period) != {'1m', '5m', '1h', '1d'}:
        return False
    return all(by_period[period] == 'REQUEST_RETURNED' for period in DEPENDENCIES[table])
