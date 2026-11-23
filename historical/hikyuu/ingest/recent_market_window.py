"""Bound recent delivery backlog without claiming unfinished long periods."""
from historical.hikyuu.ingest.daily_market_backpressure import DeliveryWindow, validate_result
from historical.hikyuu.ingest.recent_market_reconcile import LONG_TABLES, TABLES


def classify(result):
    if result.get('status') == 'SYMBOL_REQUIRES_REVIEW' or result.get('production_writes') == 'UNKNOWN':
        return 'ACK_REQUIRES_REVIEW'
    periods = result.get('periods')
    if not isinstance(periods, list) or len(periods) != len(TABLES) + len(LONG_TABLES):
        raise ValueError('Incomplete recent result inventory')
    by_table = {item.get('table'): item.get('status') for item in periods if isinstance(item, dict)}
    if len(by_table) != len(periods) or set(by_table) != set(TABLES) | set(LONG_TABLES):
        raise ValueError('Invalid recent result periods')
    if (all(by_table[table] == 'PERIOD_VERIFIED' for table in TABLES)
            and all(by_table[table] == 'HISTORICAL_LONG_PERIOD_NOT_EVALUATED' for table in LONG_TABLES)):
        return 'ACK_SEVEN_PERIODS_MATCHED_LONG_PENDING'
    return 'ACK_REQUIRES_REVIEW'


class RecentWindow(DeliveryWindow):
    def poll(self, max_results=None):
        self.check_running()
        if self.refresh is not None:
            self.refresh()
        done = []
        for digest, code in list(self.pending.items()):
            result = self.read_result(digest)
            if result is None:
                continue
            validate_result(result, self.plan_sha, self.day, code, digest)
            status = classify(result)
            self.counts[status] += 1
            done.append(digest)
            if status == 'ACK_REQUIRES_REVIEW':
                self.report(dict(status=status, code=code, bundle_sha256=digest))
            if max_results is not None and len(done) >= max_results:
                break
        for digest in done:
            del self.pending[digest]
        return len(done)


def classify_closed(result, expected):
    if result.get('status') == 'SYMBOL_REQUIRES_REVIEW' or result.get('production_writes') == 'UNKNOWN':
        return 'ACK_CLOSED_REQUIRES_REVIEW'
    periods = result.get('periods')
    if not isinstance(periods, list):
        raise ValueError('Invalid closed-period result inventory')
    actual = [(item.get('table'), item.get('period_end')) for item in periods if isinstance(item, dict)]
    if len(actual) != len(periods) or len(actual) != len(set(actual)) or set(actual) != set(expected):
        raise ValueError('Incomplete or duplicate closed-period result inventory')
    if all(isinstance(item, dict) and item.get('status') in
           ('PERIOD_VERIFIED', 'EXISTING_PERIOD_PRESERVED_UNVERIFIED') for item in periods):
        return 'ACK_CLOSED_PROCESSED_EXISTING_PRESERVED'
    return 'ACK_CLOSED_REQUIRES_REVIEW'


class ClosedWindow(DeliveryWindow):
    def __init__(self, *args, expected_periods, **kwargs):
        super().__init__(*args, **kwargs)
        self.expected_periods = expected_periods

    def poll(self, max_results=None):
        self.check_running()
        if self.refresh is not None:
            self.refresh()
        done = []
        for digest, code in list(self.pending.items()):
            result = self.read_result(digest)
            if result is None:
                continue
            validate_result(result, self.plan_sha, self.day, code, digest)
            status = classify_closed(result, self.expected_periods(code))
            self.counts[status] += 1
            done.append(digest)
            if status == 'ACK_CLOSED_REQUIRES_REVIEW':
                self.report(dict(status=status, code=code, bundle_sha256=digest))
            if max_results is not None and len(done) >= max_results:
                break
        for digest in done:
            del self.pending[digest]
        return len(done)
