"""Explicit admission evidence for the seventeen reviewed source discrepancies."""
import math
import re
from copy import deepcopy

from .daily_import_contract import source_row_hash

STATUS = 'source_cross_period_mismatch'
SCOPE = ({('20240726',s) for s in ('300990.SZ','600584.SH','688126.SH','688525.SH','688981.SH')}
         | {('20240808',s) for s in ('600584.SH','688126.SH','688525.SH','688981.SH')}
         | {('20250821',s) for s in ('300990.SZ','688126.SH','688449.SH','688981.SH')}
         | {('20240809','688981.SH'),('20240826','688981.SH'),
            ('20240905','688126.SH'),('20240909','300990.SZ')})


def validate_review(review, manifest, symbols, manifest_sha256):
    if review is None:
        return
    if (manifest.get('task_kind')!='BACKFILL' or len(symbols)!=1
            or (manifest['target_trade_date'],symbols[0]) not in SCOPE):
        raise ValueError('source quality review outside approved seventeen-day scope')
    if (review.get('quality_status')!=STATUS or review.get('date')!=manifest['target_trade_date']
            or review.get('symbol')!=symbols[0] or review.get('manifest_sha256')!=manifest_sha256
            or review.get('changed_routes')!=[] or not review.get('admission_reason')):
        raise ValueError('source quality admission identity/evidence mismatch')
    for key in ('manifest_sha256','original_report_sha256','repeat_report_sha256'):
        if not re.fullmatch('[0-9a-f]{64}',str(review.get(key,''))):
            raise ValueError('source quality evidence hash missing')
    comparisons=review.get('comparisons',[])
    expected={p+'_'+a for p in ('1m','5m','15m','30m','1h') for a in ('none','qfq','hfq')}
    if len(comparisons)!=15 or {c['route'] for c in comparisons}!=expected:
        raise ValueError('complete source comparison evidence required')
    differences=[]
    for c in comparisons:
        delta=c['minus_daily']
        for field in ('open','high','low','close','volume','amount'):
            value=float(delta[field])
            if not math.isfinite(value):
                raise ValueError('nonfinite comparison evidence')
            if field in ('open','high','low','close') and abs(value)>1e-6:
                raise ValueError('price discrepancy is not approved')
        differences.append(abs(float(delta['volume']))>1e-6)
    if not any(differences):
        raise ValueError('approved volume discrepancy missing')


def mark_reviewed_row(row):
    if row['quality_status']!='valid' or row['suspend_flag']!=0:
        raise ValueError('cannot replace suspension status with source discrepancy')
    result=deepcopy(row)
    result['quality_status']=STATUS
    result['source_row_hash']=source_row_hash(result)
    return result
