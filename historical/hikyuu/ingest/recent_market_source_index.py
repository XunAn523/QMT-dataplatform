"""Index immutable daily source evidence for later closed-period verification."""
from historical.hikyuu.ingest.daily_market_bundle import encode_candidates, load_bundle
from historical.hikyuu.ingest.daily_scratch_publication import digest
from historical.hikyuu.ingest.recent_market_downloads import available as downloads_available


def inspect(folder, bundle_sha256):
    report, raw = load_bundle(folder, bundle_sha256)
    candidates, evidence = encode_candidates(report, raw)
    rows = candidates.get('day_k', [])
    source = evidence.get('day_k', {})
    ok = (downloads_available(report, 'day_k') and len(rows) == 1 and source.get('status') == 'ENCODED_NOT_APPROVED'
          and source.get('other_loss_rows') == 0)
    return dict(schema='recent-daily-source-index-v1', code=report['code'], trade_day=report['trade_day'],
                bundle_sha256=bundle_sha256, status='DAILY_SOURCE_CAPTURED' if ok else 'SOURCE_REQUIRES_REVIEW',
                encoded_day=rows[0] if ok else None, encoded_day_sha256=digest(rows[0]) if ok else None,
                cache_deleted=False, source_completeness_verified=False)
