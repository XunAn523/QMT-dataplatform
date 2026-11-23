"""Reconcile one authenticated historical daily bundle under shared locks."""
from pathlib import Path

from historical.hikyuu.ingest.daily_market_bundle import encode_candidates, load_bundle
from historical.hikyuu.ingest.daily_scratch_publication import digest as content_digest
from historical.hikyuu.ingest.recent_market_downloads import available as downloads_available
from historical.hikyuu.ingest.recent_market_reconcile import LONG_TABLES, TABLES, PriorityPause, reconcile_period


def process(db, folder, bundle_sha256, plan, calendar, control, *, lock_factory, may_start,
            execute=False, allowed_symbols=None, write_guard=None):
    """A partial result never asserts historical long-period or source completeness."""
    report, raw = load_bundle(folder, bundle_sha256)
    code, day = report['code'], report['trade_day']
    allowed = ({row['symbol'] for row in plan['securities']} if allowed_symbols is None else allowed_symbols)
    if (plan.get('schema') != 'terminal-recent-continuity-plan-v1'
            or code not in allowed
            or not plan['start'] <= day <= plan['end']
            or day not in calendar['markets'][code[-2:]]['days']):
        raise ValueError('Source outside authenticated recent plan or exchange calendar')
    candidates, evidence = encode_candidates(report, raw)
    periods = []
    for table in TABLES:
        item = dict(table=table, production_writes=False)
        if not downloads_available(report, table):
            item['status'] = 'DOWNLOAD_REQUIRES_REVIEW'
        elif table not in candidates or evidence[table].get('other_loss_rows') != 0:
            item.update(status='SOURCE_REQUIRES_REVIEW', source=evidence[table])
        else:
            journal = Path(control) / 'runs' / day / code.replace('.', '_') / table / bundle_sha256
            try:
                source_evidence = dict(evidence[table], candidate_sha256=content_digest(candidates[table]))
                item.update(reconcile_period(db, table, code, day, candidates[table], source_evidence,
                            journal, bundle_sha256, lock_factory=lock_factory,
                            may_start=may_start, execute=execute, write_guard=write_guard))
            except PriorityPause:
                raise
            except Exception as exc:
                item.update(status='RECONCILIATION_REQUIRES_REVIEW', error_type=type(exc).__name__,
                            production_writes='UNKNOWN' if execute else False)
        periods.append(item)
    periods.extend(dict(table=table, status='HISTORICAL_LONG_PERIOD_NOT_EVALUATED', production_writes=False)
                   for table in LONG_TABLES)
    return dict(status='SYMBOL_PARTIAL_REQUIRES_REVIEW', code=code, trade_day=day,
                bundle_sha256=bundle_sha256, periods=periods, cache_deleted=False,
                source_completeness_verified=False, historical_asof_verified=False,
                production_writes=('UNKNOWN' if any(p['production_writes'] == 'UNKNOWN' for p in periods)
                                   else any(p['production_writes'] for p in periods)))
