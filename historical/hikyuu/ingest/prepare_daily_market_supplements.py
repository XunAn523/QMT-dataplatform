"""Prepare late-listing market supplements from verified prior daily evidence."""
import argparse
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
import json
import os
from pathlib import Path
import re

from historical.hikyuu.ingest.daily_market_run_plan import load_plan
from historical.hikyuu.ingest.daily_market_backpressure import validate_result
from historical.hikyuu.ingest.daily_market_supplement_calendar import select
from historical.hikyuu.ingest.daily_market_supplement_prepare import prepare
from historical.hikyuu.ingest.daily_market_plan_supplement import extend_plan
from historical.hikyuu.ingest.daily_market_calendar import MARKETS, valid_open
from historical.hikyuu.ingest.daily_market_calendar_bundle import decode as decode_calendar
from historical.hikyuu.ingest.daily_ack_snapshot import NAME as SNAPSHOT_NAME, SnapshotReader
from historical.hikyuu.ingest.daily_suspension import valid_receipt


class SupplementNeedsReview(ValueError):
    def __init__(self,code,message,symbols=()):
        super().__init__(message)
        self.code=code
        self.symbols=sorted(set(symbols))[:5]


def _read(path, limit):
    path = Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise ValueError('Invalid supplement input file')
    return path.read_bytes()


def accepted_calendar(day, sha, original, *, calendar_root, run_root):
    directory = Path(run_root) / ('run_' + sha) / 'hikyuu_terminal_daily_results'
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError('Original daily acknowledgements unavailable')
    acknowledgements = []
    for path in sorted(directory.glob('*.json')):
        if not re.fullmatch(r'[0-9a-f]{64}\.json', path.name):
            continue
        try:
            value = json.loads(_read(path, 65536))
            if not isinstance(value, dict) or value.get('status') != 'SYMBOL_VERIFIED':
                continue
            validate_result(value, sha, day, value.get('code'), path.stem)
            evidence = value.get('calendar_evidence_sha256')
            if not isinstance(evidence, str) or not re.fullmatch(r'[0-9a-f]{64}', evidence):
                continue
            acknowledgements.append(value)
        except (OSError, ValueError, TypeError):
            continue
        if len(acknowledgements) >= 32:
            break
    calendars = []
    for path in sorted(Path(calendar_root).glob('calendar_*.json')):
        if not re.fullmatch(r'calendar_[0-9a-f]{64}\.json', path.name):
            continue
        try:
            raw = _read(path, 65536)
            item = json.loads(raw)
        except (OSError, ValueError, TypeError):
            continue
        if isinstance(item, dict) and item.get('plan_sha256') == sha and item.get('trade_day') == day:
            calendars.append(raw)
        if len(calendars) > 20000:
            raise ValueError('Calendar inventory exceeds limit')
    return select(original, sha, acknowledgements, calendars)


def weekend_closed_by_evidence(day, evidence):
    """Require all three stable, accepted calendars to bracket the weekend day."""
    target = date.fromisoformat(day)
    if target.weekday() < 5 or not isinstance(evidence, dict): return False
    future = evidence.get('trade_day')
    try:
        if not isinstance(future, str) or not day < future: return False
        for market in MARKETS:
            if not valid_open(evidence, market, future): return False
            days = evidence['markets'][market]['days']
            if (day in days or evidence['start'] > day
                    or not any(d < day for d in days) or not any(d > day for d in days)):
                return False
        return True
    except (KeyError, TypeError, ValueError):
        return False


@lru_cache(maxsize=64)
def verified_weekend_closure(day, *, plan_root, calendar_root, run_root):
    target = date.fromisoformat(day)
    today = datetime.now(timezone(timedelta(hours=8))).date()
    evidence_found = False
    for offset in range(1, 15):
        future_date = target + timedelta(days=offset)
        if future_date > today: break
        future = future_date.isoformat()
        try:
            reference = json.loads(_read(Path(plan_root)/('reference_'+future+'.json'),4096))
            sha = reference['plan_sha256']
            if (reference.get('schema') != 'terminal-daily-plan-reference-v1'
                    or reference.get('trade_day') != future or not re.fullmatch(r'[0-9a-f]{64}',sha)):
                continue
            original = _read(Path(plan_root)/('plan_'+sha+'.json'),4*1024*1024)
            if load_plan(original,sha)['trade_day'] != future: continue
            calendar_sha, payload = accepted_calendar(future,sha,original,calendar_root=calendar_root,run_root=run_root)
            evidence = decode_calendar(payload,calendar_sha,sha,future)
            if not weekend_closed_by_evidence(day,evidence): return False
            evidence_found = True
        except (OSError,ValueError,KeyError,TypeError):
            continue
    return evidence_found


def verify_original_additions(day, sha, original, additions, *, run_root):
    """Being listed in a frozen plan does not prove that capture completed."""
    original_symbols={row['symbol'] for row in load_plan(original,sha)['securities']}
    expected={row['code']+'.'+row['market'] for row in additions
              if row['code']+'.'+row['market'] in original_symbols
              and row['startDate']<=int(day.replace('-',''))}
    if not expected: return
    directory=Path(run_root)/('run_'+sha)/'hikyuu_terminal_daily_results'
    snapshot=directory/SNAPSHOT_NAME
    if (directory.is_symlink() or not directory.is_dir() or snapshot.is_symlink()
            or not snapshot.is_file()):
        raise SupplementNeedsReview('ORIGINAL_ACK_UNAVAILABLE','Original daily acknowledgements unavailable',expected)
    class LocalFiles:
        def open(self,path,mode): return open(path,mode)
    reader=SnapshotReader(LocalFiles(),str(directory),sha,day)
    reader.refresh(force=True)
    for code in expected:
        receipts=[item for item in reader.entries.values() if item.get('code')==code]
        if not receipts or not (all(item.get('status')=='SYMBOL_VERIFIED' for item in receipts)
                                or all(valid_receipt(item,day) for item in receipts)):
            raise SupplementNeedsReview('ORIGINAL_ACK_REVIEW','Original daily addition needs reconciliation: '+code,[code])


def plan_day(day, additions, *, plan_root, calendar_root, run_root, manifest_root, audit_only=False):
    reference = json.loads(_read(Path(plan_root) / ('reference_' + day + '.json'), 4096))
    if not isinstance(reference, dict):
        raise ValueError('Invalid original daily plan reference')
    sha = reference.get('plan_sha256')
    if (reference.get('schema') != 'terminal-daily-plan-reference-v1'
            or reference.get('trade_day') != day or not isinstance(sha, str)
            or not re.fullmatch(r'[0-9a-f]{64}', sha)):
        raise ValueError('Invalid original daily plan reference')
    original = _read(Path(plan_root) / ('plan_' + sha + '.json'), 4*1024*1024)
    if load_plan(original, sha)['trade_day'] != day:
        raise ValueError('Original plan trade day differs')
    _, _, listing_dates = extend_plan(original, sha, additions)
    run = Path(run_root) / ('run_' + sha)
    if (reference.get('reference_status') == 'REFERENCE_WEEKEND_NOT_SCHEDULED'
            and date.fromisoformat(day).weekday() >= 5 and not run.exists() and not run.is_symlink()
            and verified_weekend_closure(day,plan_root=plan_root,calendar_root=calendar_root,run_root=run_root)):
        return dict(status='SUPPLEMENT_NOT_REQUIRED',trade_day=day,production_writes=False,
                    reason='VERIFIED_WEEKEND_CLOSED')
    verify_original_additions(day,sha,original,additions,run_root=run_root)
    if not any(listed <= day for listed in listing_dates.values()):
        return dict(status='SUPPLEMENT_NOT_REQUIRED', trade_day=day,
                    production_writes=False, reason='NO_MISSING_LISTED_SECURITIES')
    if audit_only:
        raise SupplementNeedsReview('UNPUBLISHED_DISCOVERY','Unpublished discovery cannot authorize a supplement',
                                    [code for code,listed in listing_dates.items() if listed<=day])
    calendar_sha, calendar = accepted_calendar(day,sha,original,calendar_root=calendar_root,run_root=run_root)
    return prepare(original, sha, calendar, calendar_sha, additions,
                   plan_root=plan_root, calendar_root=calendar_root, manifest_root=manifest_root)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lookback-days', type=int, default=31)
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0 or not 1 <= args.lookback_days <= 31:
        raise ValueError('Supplement planner requires Linux root and a bounded lookback')
    from historical.hikyuu.ingest.run_daily_market_delivery import (
        BASE, PLAN_ROOT, CALENDAR_ROOT, RUN_ROOT, auth_and_db)
    from historical.hikyuu.ingest.prepare_daily_market_plan import OUTPUT
    import sys
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'migration'))
    from reference_supplement_evidence import verified_additions, verified_existing_observations
    control = BASE / 'daily_incremental'
    manifest_root = OUTPUT.parent / 'hikyuu_market_daily_supplements'
    now = datetime.now(timezone(timedelta(hours=8)))
    _, db = auth_and_db()
    reports = []
    counts = dict(prepared=0, not_required=0, deferred=0)
    examples = []
    for path in sorted((control / 'stock-discovery').glob('run_*/report.json')):
        if path.is_symlink() or not path.is_file() or path.stat().st_mtime < now.timestamp() - args.lookback_days*86400:
            continue
        try:
            report = json.loads(_read(path, 2*1024*1024))
            if not isinstance(report, dict):
                raise ValueError('Invalid discovery report')
        except (OSError, ValueError, TypeError) as exc:
            counts['deferred'] += 1
            if len(examples) < 5:
                examples.append(dict(report_directory=str(path.parent), error_type=type(exc).__name__))
            continue
        if report.get('status') != 'STOCK_DISCOVERY_VERIFIED':
            continue
        candidates=report.get('candidates')
        observation=(candidates and not report.get('publication_directory')
                     and report.get('production_writes') is False and report.get('inserted_rows') == 0)
        if type(candidates) is not int or candidates < 0 or (candidates and not report.get('publication_directory') and not observation):
            counts['deferred'] += 1
            if len(examples) < 5:
                examples.append(dict(report_directory=str(path.parent),error_type='MISSING_DISCOVERY_PUBLICATION'))
            continue
        if candidates == 0: continue
        reports.append((path.parent,bool(observation)))
    for directory,audit_only in reports:
        try:
            additions = (verified_existing_observations if audit_only else verified_additions)(control,directory,db)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            counts['deferred'] += 1
            if len(examples) < 5:
                examples.append(dict(report_directory=str(directory), error_type=type(exc).__name__))
            continue
        if not additions:
            continue
        earliest = min(int(row['startDate']) for row in additions)
        for offset in range(args.lookback_days):
            day = (now.date() - timedelta(days=offset)).isoformat()
            if int(day.replace('-', '')) < earliest:
                continue
            if not (PLAN_ROOT / ('reference_' + day + '.json')).is_file():
                if (date.fromisoformat(day).weekday() >= 5 and verified_weekend_closure(
                        day,plan_root=PLAN_ROOT,calendar_root=CALENDAR_ROOT,run_root=RUN_ROOT)):
                    counts['not_required'] += 1
                else:
                    counts['deferred'] += 1
                    if len(examples) < 5:
                        examples.append(dict(trade_day=day,error_type='MISSING_ORIGINAL_PLAN'))
                continue
            try:
                result = plan_day(day, additions, plan_root=PLAN_ROOT,
                                  calendar_root=CALENDAR_ROOT, run_root=RUN_ROOT,
                                  manifest_root=manifest_root,audit_only=audit_only)
                counts['prepared' if result['status'] == 'SUPPLEMENT_PREPARED_NOT_PUBLISHED'
                       else 'not_required'] += 1
            except (OSError, ValueError, KeyError, TypeError) as exc:
                counts['deferred'] += 1
                if len(examples) < 5:
                    item=dict(trade_day=day,error_type=getattr(exc,'code',type(exc).__name__))
                    if isinstance(exc,SupplementNeedsReview) and exc.symbols: item['symbols']=exc.symbols
                    examples.append(item)
    print(json.dumps(dict(status='SUPPLEMENT_PLANNING_FINISHED', discovery_reports=len(reports),
                          counts=counts, deferred_examples=examples,
                          production_writes=False, cache_deleted=False)), flush=True)
    return 2 if counts['deferred'] else 0


if __name__ == '__main__':
    raise SystemExit(main())
