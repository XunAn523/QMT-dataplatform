"""User-approved L1 replacement; L2 lane documents remain byte-for-byte equivalent.

Pure preparation only: this module does not access the SDK, network or services.
"""
from copy import deepcopy
from hashlib import sha256
import json

from realtime.poller_owner.replay_callback_adapter import (
    subscription_config_hash, validate_subscription_parity_manifest,
)

BASE_MANIFEST_SHA256 = '76d6c4b56e06dfe5257e805fa5181be8fbf11fcbffc114d1abce73284c387a4b'
TARGET_L1 = (
    '000333.SZ', '000538.SZ', '000651.SZ', '000858.SZ', '002032.SZ', '301551.SZ',
    '600519.SH', '600938.SH', '600941.SH', '601088.SH', '601318.SH',
    '688126.SH', '688449.SH', '688798.SH', '688981.SH',
    '920005.BJ', '920018.BJ', '920022.BJ', '920029.BJ', '920037.BJ', '920086.BJ',
    '920098.BJ', '920100.BJ', '920101.BJ', '920124.BJ', '920128.BJ', '920156.BJ',
    '920161.BJ', '920181.BJ', '920189.BJ', '920220.BJ',
)


def make_manifest(previous, *, approved_at_utc):
    if validate_subscription_parity_manifest(previous):
        raise ValueError('invalid subscription manifest')
    document = deepcopy(previous)
    l1 = next(item for item in document['subscriptions'] if item['lane'] == 'l1tick')
    l2 = [item for item in previous['subscriptions'] if item['lane'] != 'l1tick']
    if len(l2) != 3 or any(item['symbols'] != l2[0]['symbols'] for item in l2):
        raise ValueError('L2 lane scopes differ')
    l1['symbols'] = list(TARGET_L1)
    l1['markets'] = sorted({symbol.rsplit('.', 1)[1] for symbol in TARGET_L1})
    document.update(manifest_id='qmt-l1-31-l2-unchanged-20261118-v1',
        approval_reference='conversation-20261118-exact-l1-31-replace-l2-unchanged-restart',
        approved_at_utc=approved_at_utc)
    scope = dict(l1=TARGET_L1, l2=l2[0]['symbols'])
    document['source_config_export_sha256'] = sha256(json.dumps(
        scope, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    document['subscription_config_hash'] = subscription_config_hash(document)
    if validate_subscription_parity_manifest(document):
        raise ValueError('invalid candidate subscription manifest')
    assert document['subscriptions'][1:] == previous['subscriptions'][1:]
    return (json.dumps(document, sort_keys=True, indent=2) + '\n').encode()


def prepare_manifest(raw, *, approved_at_utc):
    if sha256(raw).hexdigest() != BASE_MANIFEST_SHA256:
        raise ValueError('production manifest differs from reviewed baseline')
    return make_manifest(json.loads(raw), approved_at_utc=approved_at_utc)
