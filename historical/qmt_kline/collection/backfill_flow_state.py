#coding:gbk
"""Shared durable flow contract; standard library only, QMT Python 3.6."""
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import time
import uuid
import math
import threading
import bisect
import itertools

CONTRACT = "backfill_stream_v1"
RUNTIME_VERSION = 'stream_runtime_v6'
DAY_RUNTIME_VERSION = 'backfill_day_runtime_v4'
WINDOWS_REPLACE_ATTEMPTS = 80  # At most about 15.5 seconds of sharing retries.
PERIODS = ('1m', '5m', '15m', '30m', '1h', '1d')
DERIVED_TASKS = 'LISTING_CALENDAR_V1'
COMPACT_CONFIRMATION_CONTRACT = 'backfill_day_member_confirmation_v1'
DAY_ACK_REFERENCE_CONTRACT = 'backfill_day_member_ack_reference_v1'
_PLAN_CACHE = {}
_PLAN_LOCK = threading.RLock()


def _immutable(*args, **kwargs):
    raise TypeError('sealed plan is immutable')


class FrozenList(list):
    __setitem__ = __delitem__ = append = extend = insert = pop = remove = clear = sort = reverse = _immutable
    __iadd__ = __imul__ = _immutable


class FrozenDict(dict):
    __setitem__ = __delitem__ = clear = pop = popitem = setdefault = update = __ior__ = _immutable


def _freeze(value):
    if isinstance(value, dict):
        return FrozenDict((k, _freeze(v)) for k, v in value.items())
    if isinstance(value, list):
        return FrozenList(_freeze(v) for v in value)
    return value


class SealedPlan(FrozenDict):
    def __getitem__(self, name):
        if name == 'tasks' and dict.get(self, 'task_format') == DERIVED_TASKS:
            return self.derived_tasks
        return dict.__getitem__(self, name)


def plan_days(plan):
    if plan.get('task_format') != DERIVED_TASKS:
        return sorted(set(task['date'] for task in plan['tasks']))
    first = {}
    for symbol in plan['symbols']:
        market = symbol[-2:]
        listing = plan['listed_dates'][symbol]
        first[market] = min(first.get(market, listing), listing)
    return sorted(set(day for market, dates in plan['calendars'].items()
                      for day in dates if market in first and day >= first[market]))


def day_tasks(plan, date):
    if plan.get('task_format') != DERIVED_TASKS:
        return [task for task in plan['tasks'] if task['date'] == date]
    calendars = (plan.calendar_sets if isinstance(plan, SealedPlan)
                 else plan['calendars'])
    return [{'date': date, 'symbol': symbol} for symbol in plan['symbols']
            if date >= plan['listed_dates'][symbol] and
            date in calendars[symbol[-2:]]]


class DerivedTaskSequence:
    """Legacy sequence access without materialising every stock/day task."""
    def __init__(self, plan):
        self.plan = plan
        self.days = plan_days(plan)
        self.count = plan['task_count']

    def __len__(self):
        return self.count

    def __iter__(self):
        for date in self.days:
            for task in day_tasks(self.plan, date):
                yield task

    def __getitem__(self, index):
        if isinstance(index, slice):
            return list(itertools.islice(self, *index.indices(self.count)))
        if index < 0:
            index += self.count
        if not 0 <= index < self.count:
            raise IndexError(index)
        for date in self.days:
            tasks = day_tasks(self.plan, date)
            if index < len(tasks):
                return tasks[index]
            index -= len(tasks)
        raise IndexError(index)


def read(path):
    with open(path, encoding="utf-8") as stream:
        content = stream.read()
    return json.loads(content)


def digest(path):
    value = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1048576), b""):
            value.update(chunk)
    return value.hexdigest()


def canonical(value):
    if isinstance(value, SealedPlan):
        return value.content_sha256
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                    ensure_ascii=True).encode("ascii")).hexdigest()


def save(path, value):
    path = os.fspath(path)
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    temporary = path + "." + uuid.uuid4().hex + ".partial"
    try:
        with open(temporary, "w", encoding="utf-8") as stream:
            json.dump(value, stream, sort_keys=True, ensure_ascii=True)
            stream.flush()
            os.fsync(stream.fileno())
        for attempt in range(WINDOWS_REPLACE_ATTEMPTS):
            try:
                os.replace(temporary, path)
                break
            except OSError as exc:
                # Windows readers can briefly deny delete-sharing. Keep the old
                # complete JSON visible; never truncate it or relax permissions.
                if os.name != 'nt' or getattr(exc, 'winerror', None) not in (5, 32, 33):
                    raise
                if attempt == WINDOWS_REPLACE_ATTEMPTS - 1:
                    from .backfill_retry import ReplaceBusy
                    failure = ReplaceBusy(exc.errno, 'atomic replacement busy', path)
                    failure.winerror = exc.winerror
                    raise failure from exc
                time.sleep(min(.05 * (2 ** attempt), .2))
    finally:
        try:
            os.unlink(temporary)
        except OSError:
            # Only this call's unpublished temporary file; preserve the original
            # error if another process also prevents its removal.
            pass
    if os.name == "posix":
        descriptor = os.open(os.path.dirname(os.path.abspath(path)), os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def key(task):
    return task["date"] + "_" + task["symbol"]


def plan_periods(plan):
    values = plan.get('periods', list(PERIODS))
    if (not isinstance(values, list) or not values or
            values != [period for period in PERIODS if period in values] or
            len(values) != len(set(values))):
        raise ValueError('invalid frozen periods')
    return tuple(values)


def validate_plan(plan):
    if isinstance(plan, SealedPlan):
        return plan
    if (plan.get("contract") != CONTRACT or
            not re.match(r"^[A-Za-z0-9_-]{1,100}$", plan.get("task_id", "")) or
            plan.get("start_date") != "20240307" or plan.get("end_date") != "20260904"):
        raise ValueError("invalid frozen stream plan identity")
    plan_periods(plan)
    symbols = plan["symbols"]
    if not symbols or symbols != sorted(set(symbols)):
        raise ValueError("invalid frozen symbols")
    if set(plan["listed_dates"]) != set(symbols):
        raise ValueError("listing coverage mismatch")
    derived = plan.get('task_format') == DERIVED_TASKS
    if plan.get('task_format') not in (None, DERIVED_TASKS):
        raise ValueError('unknown task format')
    expected = []
    count = 0
    if derived:
        exceptions = plan.get('scope_exceptions', [])
        if (not isinstance(exceptions, list) or
                len(exceptions) != len(set(item.get('symbol') for item in exceptions
                                           if isinstance(item, dict)))):
            raise ValueError('invalid plan scope exceptions')
        for item in exceptions:
            if (not isinstance(item, dict) or
                    not isinstance(item.get('symbol'), str) or
                    not re.match(r'^[0-9]{6}\.(SH|SZ|BJ)$', item['symbol']) or
                    item['symbol'] in symbols or
                    item.get('reason') != 'IPO_ISSUE_AFTER_FIXED_END' or
                    not isinstance(item.get('issue_date'), str) or
                    len(item['issue_date']) != 8 or not item['issue_date'].isdigit() or
                    item['issue_date'] <= plan['end_date'] or
                    not isinstance(item.get('source_url'), str) or
                    not item['source_url'].startswith('https://www.cninfo.com.cn/')):
                raise ValueError('invalid plan scope exception')
            try:
                dt.datetime.strptime(item['issue_date'], '%Y%m%d')
            except ValueError:
                raise ValueError('invalid plan issue date')
        if set(plan['calendars']) != set(symbol[-2:] for symbol in symbols):
            raise ValueError('calendar market coverage mismatch')
        for dates in plan['calendars'].values():
            if not dates or dates != sorted(set(dates)) or dates[0] != plan['start_date'] or dates[-1] != plan['end_date']:
                raise ValueError('invalid calendar bounds')
            for day in dates:
                dt.datetime.strptime(day, '%Y%m%d')
                if len(day) != 8:
                    raise ValueError('invalid calendar date')
    for symbol in symbols:
        if not re.match(r"^[0-9]{6}\.(SH|SZ|BJ)$", symbol):
            raise ValueError("invalid symbol")
        listing = plan["listed_dates"][symbol]
        dt.datetime.strptime(listing, "%Y%m%d")
        if len(listing) != 8 or not "19900101" <= listing <= plan["end_date"]:
            raise ValueError("invalid listing date")
        dates = plan["calendars"][symbol[-2:]]
        if derived:
            count += len(dates) - bisect.bisect_left(dates, max(plan['start_date'], listing))
        else:
            if not dates or dates != sorted(set(dates)) or dates[0] != plan['start_date'] or dates[-1] != plan['end_date']:
                raise ValueError('invalid calendar bounds')
            for day in dates:
                dt.datetime.strptime(day, '%Y%m%d')
                if len(day) != 8:
                    raise ValueError('invalid calendar date')
                if day >= max(plan["start_date"], listing):
                    expected.append({"date": day, "symbol": symbol})
    if derived:
        if ('tasks' in plan or type(plan.get('task_count')) is not int or
                count < 1 or plan['task_count'] != count):
            raise ValueError('derived task count mismatch')
        return plan
    expected.sort(key=lambda item: (item["date"], item["symbol"]))
    if plan["tasks"] != expected:
        raise ValueError("frozen task coverage mismatch")
    return plan


def load_plan(path):
    path = os.path.abspath(os.fspath(path))
    with _PLAN_LOCK:
        signature = tuple((s.st_size, s.st_mtime_ns, s.st_ctime_ns, s.st_ino)
                          for s in (os.stat(path), os.stat(path + '.seal')))
        cached = _PLAN_CACHE.get(path)
        if cached and cached[0] == signature:
            return cached[1]
        with open(path, 'rb') as stream:
            raw = stream.read()
        if read(path + '.seal')['sha256'] != hashlib.sha256(raw).hexdigest():
            raise ValueError('plan seal changed')
        value = validate_plan(json.loads(raw.decode('utf-8')))
        plan = SealedPlan(_freeze(value))
        plan.content_sha256 = canonical(value)
        if plan.get('task_format') == DERIVED_TASKS:
            plan.calendar_sets = {market: frozenset(dates)
                                  for market, dates in plan['calendars'].items()}
            plan.derived_tasks = DerivedTaskSequence(plan)
        else:
            plan.task_keys = frozenset(key(t) for t in plan['tasks'])
        if len(_PLAN_CACHE) >= 8:
            _PLAN_CACHE.clear()
        _PLAN_CACHE[path] = (signature, plan)
        return plan


def contains_task(plan, task):
    if plan.get('task_format') == DERIVED_TASKS:
        date, symbol = task.get('date'), task.get('symbol')
        if symbol not in plan['listed_dates'] or date is None:
            return False
        dates = (plan.calendar_sets[symbol[-2:]] if isinstance(plan, SealedPlan)
                 else plan['calendars'][symbol[-2:]])
        return plan['start_date'] <= date <= plan['end_date'] and date >= plan['listed_dates'][symbol] and date in dates
    return key(task) in plan.task_keys if isinstance(plan, SealedPlan) else task in plan['tasks']


def review_pending(root, plan, task, record):
    path = os.path.join(root, 'reviews', key(task) + '.json')
    if not os.path.exists(path):
        return False
    value = read(path)
    expected = identity(plan, task, record['report_sha256'])
    if value.get('status') != 'REVIEW_REQUIRED' or any(value.get(k) != v for k, v in expected.items()):
        raise ValueError('review identity changed')
    return True


def identity(plan, task, report_sha):
    return {"contract": CONTRACT, "task_id": plan["task_id"], "plan_sha256": canonical(plan),
            "date": task["date"], "symbol": task["symbol"], "report_sha256": report_sha}


def validate_ack(ack, expected):
    payload = ack["payload"]
    if ack.get("sha256") != canonical(payload):
        raise ValueError("ACK checksum mismatch")
    if payload.get('status') == 'BACKFILL_EMPTY_VERIFIED':
        from .backfill_suspension import validate_request
        validate_request(payload)
        if payload.get('database_written') is not False:
            raise ValueError('empty ACK must not claim database writes')
    elif payload.get('status') == 'BACKFILL_GROUP_VERIFIED':
        from .backfill_group_state import validate_group_ack
        validate_group_ack(payload)
    elif payload.get('status') == 'BACKFILL_DAY_VERIFIED':
        from .backfill_day_ack import validate_day_ack
        validate_day_ack(payload)
    elif payload.get("status") != "BACKFILL_VERIFIED":
        raise ValueError("ACK is not verified")
    elif payload.get('kind') == 'SUSPENSION_EMPTY':
        raise ValueError('empty ACK cannot claim data import')
    for name, value in expected.items():
        if payload.get(name) != value:
            raise ValueError("ACK identity mismatch: " + name)
    if not re.match(r"^backfill_[0-9]{8}_[a-f0-9]{16}$", payload.get("run_id", "")):
        raise ValueError("unsafe ACK run id")
    for field in ("manifest_sha256", "receipt_sha256"):
        if not re.match(r"^[a-f0-9]{64}$", payload.get(field, "")):
            raise ValueError("invalid ACK evidence")
    return payload


def confirmed(root, plan, task, record):
    path = os.path.join(root, "confirmed", key(task) + ".json")
    if not os.path.exists(path):
        return False
    value = read(path)
    if value.get('contract') == DAY_ACK_REFERENCE_CONTRACT:
        validate_day_ack_reference(root, plan, task, record, value)
        return True
    if value.get('contract') == COMPACT_CONFIRMATION_CONTRACT:
        validate_compact_confirmation(root, plan, task, record, value)
        return True
    validate_ack(value, identity(plan, task, record["report_sha256"]))
    return True


def day_ack_reference(plan, task, report_sha256, ack_sha256, run_id,
                      request_sha256, bundle_sha256, member_index):
    return {'contract': DAY_ACK_REFERENCE_CONTRACT,
            'status': 'DAY_MEMBER_ACK_REFERENCED',
            'task_id': plan['task_id'], 'plan_sha256': canonical(plan),
            'date': task['date'], 'symbol': task['symbol'],
            'report_sha256': report_sha256, 'ack_sha256': ack_sha256,
            'run_id': run_id, 'request_sha256': request_sha256,
            'bundle_sha256': bundle_sha256, 'member_index': member_index}


def validate_day_ack_reference(root, plan, task, record, value, cache=None):
    """Validate one small member reference against its immutable day evidence."""
    cache = {} if cache is None else cache

    def cached(path):
        key = os.fspath(path)
        if key not in cache:
            cache[key] = read(key)
        return cache[key]

    def cached_sha(path):
        key = ('day_ack_reference_sha256', os.fspath(path))
        if key not in cache:
            cache[key] = canonical(cached(path))
        return cache[key]

    date, run_id = task['date'], value.get('run_id')
    index = value.get('member_index')
    if (not re.fullmatch(r'backfill_[0-9]{8}_[a-f0-9]{16}', run_id or '') or
            type(index) is not int or index < 0):
        raise ValueError('invalid day ACK reference position')
    request = None
    for name in (date + '.json', run_id + '.json'):
        path = os.path.join(root, 'day_requests', name)
        if os.path.exists(path):
            candidate = cached(path)
            if cached_sha(path) == value.get('request_sha256'):
                request = candidate
                request_path = path
                break
    if request is None:
        # A reviewed member can be delivered in a date_0001 supplement.
        # Keep the ordinary date/run-id lookup fast and search supplements
        # only when neither canonical request owns this ACK reference.
        directory = os.path.join(root, 'day_requests')
        for name in sorted(os.listdir(directory)) if os.path.isdir(directory) else ():
            if not re.fullmatch(re.escape(date) + r'_[0-9]{4}\.json', name):
                continue
            path = os.path.join(directory, name)
            if cached_sha(path) == value.get('request_sha256'):
                request = cached(path)
                request_path = path
                break
    bundle_path = os.path.join(root, 'day_ack_bundles', run_id + '.json')
    if request is None or not os.path.exists(bundle_path):
        raise ValueError('day ACK reference evidence missing')
    bundle = cached(bundle_path)
    members = request.get('descriptor', {}).get('members', [])
    entries = bundle.get('entries', [])
    if index >= len(members) or index >= len(entries):
        raise ValueError('day ACK reference position changed')
    member, entry = members[index], entries[index]
    expected = day_ack_reference(
        plan, task, record['report_sha256'], entry.get('sha256'), run_id,
        cached_sha(request_path), cached_sha(bundle_path), index)
    if (value != expected or key(member) != key(task) or
            request.get('contract') != 'backfill_day_request_v1' or
            request.get('task_id') != plan['task_id'] or
            request.get('plan_sha256') != canonical(plan) or
            request.get('date') != date or request.get('run_id') != run_id or
            bundle.get('contract') != 'backfill_day_ack_bundle_v1' or
            bundle.get('status') != 'DAY_ACKS_PUBLISHED' or
            bundle.get('members') != len(members) or
            len(entries) != len(members) or
            member.get('report_sha256') != record.get('report_sha256') or
            entry.get('task') != key(task) or
            bundle.get('task_id') != plan['task_id'] or
            bundle.get('plan_sha256') != canonical(plan) or
            bundle.get('date') != date or bundle.get('run_id') != run_id or
            bundle.get('request_sha256') != cached_sha(request_path)):
        raise ValueError('day ACK reference identity changed')
    return True


def compact_confirmation(plan, task, report_sha256, ack_sha256,
                         day_confirmation_sha256):
    return {'contract': COMPACT_CONFIRMATION_CONTRACT,
            'status': 'DAY_MEMBER_CONFIRMED_COMPACT',
            'task_id': plan['task_id'], 'plan_sha256': canonical(plan),
            'date': task['date'], 'symbol': task['symbol'],
            'report_sha256': report_sha256, 'ack_sha256': ack_sha256,
            'day_confirmation_sha256': day_confirmation_sha256}


def validate_compact_confirmation(root, plan, task, record, value,
                                  allow_missing_day=False):
    date = task['date']
    cleanup_path = os.path.join(root, 'day_source_cleanup', date + '.json')
    if not os.path.exists(cleanup_path):
        raise ValueError('compact confirmation has no cleanup proof')
    cleanup = read(cleanup_path)
    confirmation_sha = value.get('day_confirmation_sha256')
    if (cleanup.get('contract') != 'backfill_day_source_cleanup_v1' or
            cleanup.get('status') != 'CLEANED' or
            cleanup.get('task_id') != plan['task_id'] or
            cleanup.get('plan_sha256') != canonical(plan) or
            cleanup.get('date') != date or
            cleanup.get('day_confirmation_sha256') != confirmation_sha):
        raise ValueError('compact confirmation cleanup proof changed')
    expected = compact_confirmation(
        plan, task, record['report_sha256'], value.get('ack_sha256'),
        confirmation_sha)
    if value != expected:
        raise ValueError('compact confirmation identity changed')
    confirmation_path = os.path.join(root, 'day_confirmed', date + '.json')
    if os.path.exists(confirmation_path):
        if canonical(read(confirmation_path)) != confirmation_sha:
            raise ValueError('compact confirmation day proof changed')
    elif not allow_missing_day:
        raise ValueError('compact confirmation has no completed day proof')
    return True


def permit_reason(permit, plan, now=None):
    now = time.time() if now is None else now
    if (permit.get("contract") != CONTRACT or permit.get("task_id") != plan["task_id"] or
            permit.get("plan_sha256") != canonical(plan)):
        return "COORDINATION_IDENTITY"
    stamp = permit.get('updated_epoch')
    if type(stamp) not in (int, float) or not math.isfinite(stamp):
        return 'COORDINATION_INVALID'
    age = now - stamp
    if age < -5 or age > 60:
        return "COORDINATION_STALE"
    if permit.get('allowed') is True and permit.get('reason') is None:
        return None
    reason = permit.get('reason')
    return reason if isinstance(reason, str) and reason else 'DAILY_PRIORITY'


def admission(root, plan, cache_path, max_batches=10, max_bytes=1073741824,
              min_free_bytes=50 * 1024**3, current_key=None, skip_spool_scan=False):
    if os.path.exists(os.path.join(root, "STOP")):
        return "MANUAL_STOP"
    try:
        reason = permit_reason(read(os.path.join(root, "permit.json")), plan)
    except (OSError, ValueError, KeyError, TypeError):
        return "COORDINATION_UNAVAILABLE"
    if reason:
        return reason
    for path in (root, cache_path):
        if not path or not os.path.isdir(path) or shutil.disk_usage(path).free < min_free_bytes:
            return "DISK_LOW"
    pending_root = os.path.join(root, 'pending')
    if max_batches is None:
        pending = 0  # Day-mode reservations enforce backlog independently.
    elif os.path.isdir(pending_root):
        pending = 0
        for name in os.listdir(pending_root):
            if not name.endswith('.json') or name == str(current_key) + '.json':
                continue
            task = read(os.path.join(pending_root, name))
            marker = os.path.join(root, 'tasks', name)
            if not os.path.exists(marker) or (not confirmed(root, plan, task, read(marker)) and
                                             not review_pending(root, plan, task, read(marker))):
                pending += 1
    else:
        pending = 0
        for task in plan["tasks"]:
            marker = os.path.join(root, "tasks", key(task) + ".json")
            if os.path.exists(marker) and not confirmed(root, plan, task, read(marker)):
                pending += 1
    if max_batches is not None and pending >= max_batches:
        return "BACKLOG_BATCHES"
    review_root = os.path.join(root, 'reviews')
    if os.path.isdir(review_root) and len([n for n in os.listdir(review_root) if n.endswith('.json') and
            not os.path.exists(os.path.join(root, 'confirmed', n))]) >= 100:
        return 'REVIEW_BACKLOG_LIMIT'
    if skip_spool_scan:
        return None
    cleanup_sources = [None]
    source_root = os.path.abspath(os.path.join(root, 'source'))

    def source_cleanup_owns(path):
        try:
            relative = os.path.relpath(os.path.abspath(path), source_root)
        except (OSError, ValueError):
            return False
        if relative == os.pardir or relative.startswith(os.pardir + os.sep):
            return False
        if cleanup_sources[0] is None:
            owned = set()
            directory = os.path.join(root, 'day_source_cleanup')
            for name in os.listdir(directory) if os.path.isdir(directory) else []:
                if not name.endswith('.json'):
                    continue
                value = read(os.path.join(directory, name))
                if (value.get('contract') == 'backfill_day_source_cleanup_v1' and
                        value.get('task_id') == plan['task_id'] and
                        value.get('plan_sha256') == canonical(plan) and
                        value.get('status') in ('CLEANING', 'CLEANED') and
                        isinstance(value.get('sources'), list) and
                        all(isinstance(item, str) and
                            re.match(r'^[A-Za-z0-9_.-]+$', item)
                            for item in value['sources'])):
                    owned.update(value['sources'])
            cleanup_sources[0] = owned
        return relative.split(os.sep, 1)[0] in cleanup_sources[0]

    def vanished_during_cleanup(exc, path):
        return (isinstance(exc, FileNotFoundError) or
                (getattr(exc, 'winerror', None) in (5, 32, 33) and
                 source_cleanup_owns(path)))

    size = 0
    stack = [os.path.join(root, directory) for directory in ('source', 'delivery')]
    while stack:
        base = stack.pop()
        try:
            entries = os.scandir(base)
        except OSError as exc:
            if vanished_during_cleanup(exc, base):
                continue
            raise
        try:
            for entry in entries:
                try:
                    # Reuse directory-entry metadata. Calling os.path.islink and
                    # os.path.getsize for every retained evidence file made this
                    # check grow to minutes after tens of thousands of ACKs.
                    if entry.is_symlink():
                        return 'UNSAFE_SPOOL_LINK'
                    if entry.is_dir(follow_symlinks=False):
                        stack.append(entry.path)
                    elif (not entry.name.lower().endswith(
                            ('.json', '.jsonl', '.seal', '.sha256')) and
                            entry.is_file(follow_symlinks=False)):
                        size += entry.stat(follow_symlinks=False).st_size
                except OSError as exc:
                    if not vanished_during_cleanup(exc, base):
                        raise
                    # Confirmed-day cleanup can remove an entry concurrently.
        finally:
            entries.close()
    return "BACKLOG_BYTES" if size >= max_bytes else None
