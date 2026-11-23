"""Remove only this verified backfill publication's generated intermediate tables."""
import re
from .clickhouse_daily_adapter import RAW_TABLES


def cleanup_verified(adapter, receipt):
    if receipt['status'] != 'BACKFILL_VERIFIED' or receipt['audit']['status'] != 'PASS':
        raise ValueError('verified durable receipt required before cleanup')
    if receipt['scope'] != adapter.scope.evidence():
        raise ValueError('cleanup scope mismatch')
    history = adapter._ledger_rows(receipt['run_id'])
    if not history or history[-1]['state'] != 'PUBLISHED':
        raise ValueError('cleanup requires published ledger')
    if history[-1]['manifest_sha256'] != receipt['manifest_sha256']:
        raise ValueError('cleanup manifest mismatch')
    names = []
    for item in receipt.get('cleanup_partitions',[]):
        live = adapter.config.database + '.' + RAW_TABLES[item['period']]
        if item['live'] != live or item['partition'] != adapter.scope.trade_date:
            raise ValueError('cleanup live target mismatch')
        prefix = live + '_candidate_'
        candidate = item['candidate']
        token = candidate[len(prefix):] if candidate.startswith(prefix) else ''
        if re.fullmatch('[0-9a-f]{32}',token) is None:
            raise ValueError('invalid intermediate token')
        for key, suffix in (('candidate','candidate'),('delta','delta'),('backup','before')):
            name = live + '_' + suffix + '_' + token
            if item[key] != name:
                raise ValueError('intermediate identity mismatch')
            names.append(name)
    # Validate every name before dropping any table. Live names never enter this list.
    for name in names:
        adapter.transport.query_rows('DROP TABLE IF EXISTS ' + name,{})
    return len(names)
