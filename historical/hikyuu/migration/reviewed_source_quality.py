"""Admit only the 17 previously reviewed QMT batches, with pinned receipts."""
import hashlib
import json
from pathlib import Path

STATUS = 'source_cross_period_mismatch'
RECEIPTS = Path('/data/projects/test_home/state/historical/qmt_kline/backfill_holdings_discrepancy_receipts')
# Hashes from the server's DISCREPANCY_VERIFIED receipt supplied on 2026-10-14.
PINNED = {'backfill_20240726_0f327ebb53e82744': 'dad64fa56b340f5a52939c877c31b272f55e02bf2a97c3c6c93c12ad8cbbc543',
 'backfill_20240726_53b85f51a7400461': '37e4e42f0a6862e40408760372a2bf032efd4190b49915fff3c6b3822e515083',
 'backfill_20240726_5e87ed858b738f46': '89833b172a05e2c51546b6ea610f8d20adc2d167f6df0261871852627566926a',
 'backfill_20240726_b08d12676d7911c2': 'e5eb61b114a76ccdf4bfc02fe68e094c61476ede71666153e98e7a0da1dfc32b',
 'backfill_20240726_fe426a2b80468d29': '77715d66f85cc0c6201b0e9b340094cfc9ba9984b93daf80ec72543c2c76468a',
 'backfill_20240808_12363fd1d6f8ed1d': '3a671d508be8d829f4aec0201a149fad3575d3045d4f0790cb1e98559d777f11',
 'backfill_20240808_19ae196dce2ca363': '8ceefef3966e51f54ac89f61775f1fa2bb651fa0f82fc7ecb906fb7744d2be91',
 'backfill_20240808_3c736e60e07d0190': '6b1eba09d31069d5fe25a30cec22fb4e530966c0f77507b54e62d4c1daf68609',
 'backfill_20240808_a63b778285b0ddbd': '2b146462ee660fb74ea5ecfe1d18f633ea73af035a6f621c1cd5f36eaa5a32cf',
 'backfill_20240809_a31dca5e7ae60829': '8f9cc2a5c1329df91a7d45b71062529e4b1a2ef5154b3dc7d85b1a148c897ee2',
 'backfill_20240826_3040bc8d7be8d1b5': '60d3c10799a39bbcc1e453a81f3c781e8fd53cd016606df936404976d6ac68a0',
 'backfill_20240905_af2d1eae0210266f': 'd816afa2c1b56a9a873cf1b22d8104046ac825d6a15b087634ab018bd33360b5',
 'backfill_20240909_2abe4e2e1a8c4f82': 'e39fdfc63da68487e34907ee2b64b7e52983dd8e2224cb5cb6477c864f4d27b4',
 'backfill_20250821_284a8a0e4f43f529': '3ae85d7644ff0daed290e2e6874db7c5c63aadb8841d0f63c8051452e98e6c92',
 'backfill_20250821_3a572259d82319da': 'a68f11c426fa01bd4b6d0e65ca26d5341a1eef851061c74151ca746e6a6c7f4f',
 'backfill_20250821_429d0a904dcb79fe': '06d75d5dd639406144d971bfb2866c0fa86b6a5a19d37d999990b0dc326484d7',
 'backfill_20250821_f7d93ed6850f7fb3': '43a9ba3669cbe3ea63aca183fdadfc145434f201d9404a61a82d4ef8ac655441'}


def row_identity(row):
    return (row['run_id'], row['trade_date'], row['symbol'], row['source_row_hash'])


def verify_reviewed_rows(source, receipt_root=RECEIPTS):
    approved, evidence = set(), []
    for row in source:
        if row['quality_status'] != STATUS:
            continue
        run = row.get('run_id')
        if run not in PINNED:
            raise ValueError('Unreviewed discrepancy batch: ' + str(run))
        path = receipt_root / (run + '.json')
        raw = path.read_bytes()
        checksum = hashlib.sha256(raw).hexdigest()
        if checksum != PINNED[run]:
            raise ValueError('Reviewed receipt hash changed: ' + run)
        receipt = json.loads(raw)
        scope = receipt.get('scope', {})
        audit = receipt.get('audit', {})
        if (receipt.get('status') != 'BACKFILL_VERIFIED' or receipt.get('run_id') != run
                or scope.get('trade_date') != row['trade_date'].replace('-', '')
                or scope.get('symbols') != [row['symbol']]
                or '1d' not in scope.get('periods', [])
                or 'none' not in scope.get('adjustments', [])
                or audit.get('status') != 'PASS' or audit.get('ack_eligible') is not True):
            raise ValueError('Reviewed receipt identity/audit mismatch: ' + run)
        approved.add(row_identity(row))
        evidence.append(dict(symbol=row['symbol'], date=row['trade_date'], run_id=run,
            source_row_hash=row['source_row_hash'], quality_status=STATUS,
            receipt_path=str(path), receipt_sha256=checksum,
            note='Retain original QMT values; cross-period discrepancy remains.'))
    return approved, evidence
