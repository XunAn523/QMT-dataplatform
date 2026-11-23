"""Prepare immutable supplement artifacts from verified stock additions."""
import hashlib
import json
from pathlib import Path
import re

from historical.hikyuu.ingest.daily_market_plan_supplement import extend_plan
from historical.hikyuu.ingest.daily_market_supplement_manifest import decode, encode
from historical.hikyuu.ingest.daily_market_supplement_store import bind_index, persist


def _artifact(directory, prefix, sha, limit):
    if not isinstance(sha, str) or not re.fullmatch(r'[0-9a-f]{64}', sha):
        raise ValueError('Invalid supplemental artifact digest')
    path = Path(directory) / (prefix + sha + '.json')
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise ValueError('Supplemental artifact is missing')
    payload = path.read_bytes()
    if hashlib.sha256(payload).hexdigest() != sha:
        raise ValueError('Supplemental artifact changed')
    return payload


def prepare(original, original_sha, calendar, calendar_sha, additions, *,
            plan_root, calendar_root, manifest_root):
    updated, updated_sha, dates = extend_plan(original, original_sha, additions)
    manifest, rebound = encode(original, original_sha, updated, updated_sha,
                               calendar, calendar_sha, dates)
    manifest_sha = hashlib.sha256(manifest).hexdigest()
    value = decode(manifest, manifest_sha, original, updated, calendar, rebound)
    if not value['symbols']:
        return dict(status='SUPPLEMENT_NOT_REQUIRED', trade_day=value['trade_day'],
                    not_yet_listed=value['not_yet_listed'], production_writes=False)
    plan_path, actual_plan_sha = persist(plan_root, 'plan_', updated)
    persist(calendar_root, 'calendar_', calendar)
    calendar_path, actual_calendar_sha = persist(calendar_root, 'calendar_', rebound)
    manifest_path, actual_manifest_sha = persist(manifest_root, 'supplement_', manifest)
    if (actual_plan_sha != updated_sha or actual_calendar_sha != value['calendar_sha256']
            or actual_manifest_sha != manifest_sha):
        raise ValueError('Supplement artifact identity changed')
    listing_sha = hashlib.sha256(json.dumps(dates, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    index_path, winner = bind_index(manifest_root, original_sha, updated_sha, value['trade_day'],
                                    manifest_sha, listing_sha)
    if winner != manifest_sha:
        manifest = _artifact(manifest_root, 'supplement_', winner, 65536)
        winner_value = json.loads(manifest)
        original_calendar = _artifact(calendar_root, 'calendar_',
                                      winner_value.get('original_calendar_sha256'), 65536)
        rebound = _artifact(calendar_root, 'calendar_', winner_value.get('calendar_sha256'), 65536)
        value = decode(manifest, winner, original, updated, original_calendar, rebound)
        if value['listing_dates'] != dates:
            raise ValueError('Existing supplement listing evidence differs')
        manifest_sha = winner
        manifest_path = Path(manifest_root) / ('supplement_' + winner + '.json')
        actual_calendar_sha = value['calendar_sha256']
        calendar_path = Path(calendar_root) / ('calendar_' + actual_calendar_sha + '.json')
    return dict(status='SUPPLEMENT_PREPARED_NOT_PUBLISHED', trade_day=value['trade_day'],
                symbols=value['symbols'], not_yet_listed=value['not_yet_listed'],
                plan_sha256=updated_sha, calendar_sha256=actual_calendar_sha,
                manifest_sha256=manifest_sha, plan=str(plan_path), calendar=str(calendar_path),
                manifest=str(manifest_path), index=str(index_path), historical_asof_verified=False,
                production_writes=False)
