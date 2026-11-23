"""Freeze the known recent universe and verified calendar without database writes."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import uuid

from historical.hikyuu.ingest.recent_market_plan import build, decode, encode


DELIVERY = Path('/data/projects/test_home/deliveries/historical')
CALENDARS = DELIVERY / 'hikyuu_market_recent_calendars'
PLANS = DELIVERY / 'hikyuu_market_recent_plans'
REPO = Path('/data/projects/test_home/data-platform')


def persist(directory, payload, calendar_payload):
    directory = Path(directory)
    if directory.is_symlink():
        raise ValueError('Unexpected recent plan directory')
    directory.mkdir(parents=True, exist_ok=True, mode=0o755)
    digest = hashlib.sha256(payload).hexdigest()
    decode(payload, digest, calendar_payload)
    target = directory / ('plan_' + digest + '.json')
    temporary = directory / ('.' + uuid.uuid4().hex + '.partial')
    try:
        with temporary.open('xb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.chmod(0o644)
        try:
            os.link(temporary, target)
        except FileExistsError:
            if target.is_symlink() or target.read_bytes() != payload:
                raise ValueError('Existing recent plan differs')
        fd = os.open(directory, os.O_RDONLY)
        try: os.fsync(fd)
        finally: os.close(fd)
    finally:
        temporary.unlink(missing_ok=True)
    return target, digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--calendar-sha256', required=True)
    parser.add_argument('--start', required=True)
    parser.add_argument('--end', required=True)
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('Run on the Linux server via sudo')
    if not re.fullmatch(r'[0-9a-f]{64}', args.calendar_sha256):
        raise ValueError('Invalid calendar digest')
    path = CALENDARS / ('calendar_' + args.calendar_sha256 + '.json')
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
        raise ValueError('Calendar evidence unavailable')
    calendar_payload = path.read_bytes()
    sys.path.insert(0, str(REPO / 'historical/hikyuu/migration'))
    from hikyuu_daily_incremental import auth_and_db
    _, db = auth_and_db()
    catalog = db.rows("SELECT market,code,type,valid,startDate,endDate FROM hku_base.stock "
                      "WHERE market IN ('SH','SZ','BJ') ORDER BY market,code")
    plan = build(catalog, calendar_payload, args.calendar_sha256, start=args.start, end=args.end)
    target, digest = persist(PLANS, encode(plan), calendar_payload)
    print(json.dumps(dict(status='RECENT_MARKET_PLAN_PREPARED_NO_DB_WRITES',
                          start=plan['start'], end=plan['end'], plan_sha256=digest,
                          securities=len(plan['securities']), category_counts=plan['category_counts'],
                          symbol_day_tasks=plan['symbol_day_tasks'], plan=str(target),
                          catalog_coverage_verified=False, production_writes=False)), flush=True)


if __name__ == '__main__':
    main()
