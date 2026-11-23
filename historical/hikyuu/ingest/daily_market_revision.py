"""Guarded daily revision for source-owned long-period rows.

Caller verifies the source bundle and receipt provenance, holds the daily
writer lock, and checks target schema/mutations. No timer or CLI is provided.
"""
import json
from pathlib import Path
import re
import uuid

from historical.hikyuu.ingest.daily_scratch_publication import _normalize, _save, digest
from historical.hikyuu.ingest.long_period_revision_plan import TABLES, plan_revision, validate_row


def revise_owned(db, table, code, candidate, *, as_of, snapshot_sha256, prior_receipt, control):
    if table not in TABLES or not isinstance(code,str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',code):
        raise ValueError('Invalid revision target')
    validate_row(candidate)
    number,market=code.split('.')
    if (candidate['market'],candidate['code']) != (market,number): raise ValueError('Candidate identity differs')
    condition=("market='"+market+"' AND code='"+number+"' AND date=toDateTime("+str(candidate['date'])+")")
    query=('SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume '
           'FROM hku_data.'+table+' WHERE '+condition+' ORDER BY date LIMIT 2')
    def read():
        return [_normalize(row,code) for row in db.rows(query)]
    root=Path(control)
    root.mkdir(parents=True,exist_ok=True)
    if root.is_symlink() or not root.is_dir(): raise ValueError('Invalid journal directory')
    marker,receipt=root/'revision-attempt.json',root/'revision-completed.json'
    identity=dict(table=table,code=code,as_of=as_of,snapshot_sha256=snapshot_sha256,
                  candidate_sha256=digest(candidate),prior_receipt_sha256=digest(prior_receipt))
    if marker.exists():
        prior=json.loads(marker.read_text(encoding='utf-8'))
        if prior.get('status') != 'VERIFIED' or prior.get('identity') != identity or not receipt.is_file():
            raise ValueError('Prior mutation requires reconciliation; do not retry')
        completed=json.loads(receipt.read_text(encoding='utf-8'))
        if completed.get('identity') != identity or read() != [candidate]:
            raise ValueError('Prior verified mutation no longer matches')
        return dict(completed,replay=True,mutations_this_run=0)
    before=read()
    plan=plan_revision(table,candidate,before,as_of=as_of,snapshot_sha256=snapshot_sha256,
                       prior_receipt=prior_receipt)
    if plan['status'] != 'GUARDED_REVISION_CANDIDATE':
        raise ValueError('Revision not eligible: '+plan['status'])
    if read() != before: raise ValueError('Target changed before mutation')
    values=('open','high','low','close','amount','volume')
    guard=' AND '.join(field+'='+str(before[0][field]) for field in values)
    updates=','.join(field+'='+str(candidate[field]) for field in values)
    query_id='terminal-daily-revision-'+uuid.uuid4().hex
    _save(marker,dict(status='MUTATION_PENDING_OR_ATTEMPTED',identity=identity,query_id=query_id,before=before[0]))
    statement=('ALTER TABLE hku_data.'+table+' UPDATE '+updates+" IN PARTITION '"+market+"' WHERE "+condition+' AND '+guard+
               ' SETTINGS mutations_sync=2')
    db.request(statement,write=True,query_id=query_id)
    if read() != [candidate]: raise ValueError('Post-mutation differs; do not retry')
    result=dict(status='DAILY_PERIOD_REVISION_VERIFIED',identity=identity,query_id=query_id,
                before_sha256=digest(before[0]),after_sha256=digest(candidate),production_writes=True,
                cache_deleted=False)
    _save(receipt,result)
    _save(marker,dict(status='VERIFIED',identity=identity,query_id=query_id))
    return dict(result,replay=False,mutations_this_run=1)
