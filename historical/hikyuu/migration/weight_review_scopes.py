"""Separate adjustment-action holds from capital-value/date review flags."""
import math
import hashlib
from pathlib import Path
from reviewed_weight_rules import require_effective

VERSION = '20261102-scoped-weight-review-v1'
LATEST_VERSION = '20261102-latest-valid-source-v1'
PRICE_FIELDS = ('countAsGift', 'countForSell', 'priceForSell', 'bonus', 'countOfIncreasement', 'suogu')
CAPITAL_FIELDS = ('totalCount', 'freeCount')


def policy_hash():
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def pure_capital(row):
    return isinstance(row, dict) and all(row.get(f) == 0 for f in PRICE_FIELDS)


def event_scope(event):
    reason = event.get('reason')
    if reason in ('NEW_RECORD_CANDIDATE', 'CAPITAL_UPDATE_CANDIDATE'):
        return None
    if reason == 'CAPITAL_DATE_MOVE_CANDIDATE' and pure_capital(event.get('before')):
        return 'CAPITAL_DATE'
    if reason == 'SOURCE_RECORD_DISAPPEARED' and pure_capital(event.get('before')):
        return 'CAPITAL_VALUE'
    if reason == 'INVALID_CAPITAL_OR_NEGATIVE_VALUE':
        row = event.get('after') or {}
        try:
            require_effective(row, delta=True)
        except (ValueError, KeyError, TypeError):
            return 'PRICE_ACTION'
        if all(type(row.get(f)) in (int, float) and math.isfinite(row[f]) and row[f] >= 0 for f in PRICE_FIELDS):
            return 'CAPITAL_VALUE'
    return 'PRICE_ACTION'  # Missing or unfamiliar evidence never relaxes a hold.


def scopes_for_events(events):
    return sorted({s for event in events if (s := event_scope(event)) is not None})


def ledger_scopes(value, market):
    result = {}
    for entry in value['holds'].values():
        symbol = entry['symbol']
        if symbol[0] != market:
            continue
        # Historical evidence stays authoritative even after latest events disappear.
        history = [e for item in value['change_events'].values() if item.get('symbol') == symbol
                   for e in item.get('events', [])]
        history += entry.get('latest_events', [])
        scopes = scopes_for_events(history)
        result[tuple(symbol)] = scopes or ['PRICE_ACTION']
    return result


def select_scoped(source, missing, changed, actual, classification, persistent):
    scopes = {k: set(v) for k, v in persistent.items()}
    for event in classification['events']:
        scope = event_scope(event)
        if scope:
            scopes.setdefault(tuple(event['key'][:2]), set()).add(scope)
    candidates = []
    projections = []
    blocked = set()
    for is_insert, rows in ((True, missing), (False, changed)):
        for raw in rows:
            key = raw['market'], raw['code'], int(raw['date'])
            flags = scopes.get(key[:2], set())
            if 'PRICE_ACTION' in flags:
                continue
            candidate = dict(raw)
            if flags:
                # Never move/delete a capital record to admit a dividend.
                if pure_capital(raw):
                    continue
                donors = [k for k in actual if k[:2] == key[:2] and k[2] <= key[2]]
                donor = actual[max(donors)] if donors else None
                if (donor is None or any(type(donor.get(f)) not in (int, float) or
                    not math.isfinite(donor[f]) or donor[f] < 0 for f in CAPITAL_FIELDS)
                        or donor['freeCount'] > donor['totalCount']):
                    blocked.add(key[:2])
                    continue
                for field in CAPITAL_FIELDS:
                    candidate[field] = donor[field]
                if candidate != raw:
                    projections.append(dict(key=list(key), source=raw, candidate=candidate,
                                            capital_from_key=[donor['market'], donor['code'], donor['date']]))
            if actual.get(key) != candidate:
                candidates.append((is_insert, key, candidate))
    for symbol in blocked:
        scopes.setdefault(symbol, set()).add('PRICE_ACTION')
        classification['events'].append(dict(key=[*symbol, 0], reason='NO_VALID_CAPITAL_BASELINE', symbol_held=True))
    candidates = [v for v in candidates if v[1][:2] not in blocked]
    eligible = {key for _, key, _ in candidates}
    classification.update(policy_version=VERSION,
        held_symbols=[list(k) for k in sorted(scopes)],
        price_held_symbols=[list(k) for k in sorted(scopes) if 'PRICE_ACTION' in scopes[k]],
        capital_held_symbols=[list(k) for k in sorted(scopes) if scopes[k] & {'CAPITAL_VALUE', 'CAPITAL_DATE'}],
        review_scopes=[dict(symbol=list(k), scopes=sorted(scopes[k])) for k in sorted(scopes)],
        candidate_keys=[list(k) for k in sorted(eligible)],
        capital_preserving_projections=[p for p in projections if tuple(p['key']) in eligible])
    for event in classification['events']:
        symbol = tuple(event['key'][:2])
        event['symbol_held'] = symbol in scopes
        event['price_updates_held'] = 'PRICE_ACTION' in scopes.get(symbol, set())
    return ([row for insert, _, row in candidates if insert],
            [row for insert, _, row in candidates if not insert])


def select_latest(source, missing, changed, actual, classification):
    """Overwrite valid same-key corrections; retain ambiguous withdrawals separately."""
    blocked_new_symbols = set()
    held, price_held, capital_held = set(), set(), set()
    events = []
    for event in classification['events']:
        if event['reason'] not in ('CAPITAL_DATE_MOVE_CANDIDATE', 'SOURCE_RECORD_DISAPPEARED'):
            continue
        old_key = tuple(event['key'])
        symbol = old_key[:2]
        blocked_new_symbols.add(symbol)
        held.add(symbol)
        (capital_held if pure_capital(actual[old_key]) else price_held).add(symbol)
        events.append(dict(event, symbol_held=True))
    inserts, updates = [], []
    for is_insert, rows in ((True, missing), (False, changed)):
        for row in rows:
            key = (row['market'], row['code'], int(row['date']))
            reason = None
            if not valid_latest(row):
                reason = 'INVALID_OR_UNREVIEWED_WEIGHT'
            elif is_insert and key[:2] in blocked_new_symbols:
                reason = 'AMBIGUOUS_WITHDRAWAL_NEW_EVENT'
            if reason:
                held.add(key[:2])
                price_held.add(key[:2])
            else:
                (inserts if is_insert else updates).append(row)
            events.append(dict(key=list(key), before=actual.get(key), after=row,
                reason=reason or 'LATEST_VALID_SOURCE', symbol_held=bool(reason)))
    classification.update(policy_version=LATEST_VERSION, events=events,
        held_symbols=[list(k) for k in sorted(held)],
        price_held_symbols=[list(k) for k in sorted(price_held)],
        capital_held_symbols=[list(k) for k in sorted(capital_held)],
        candidate_keys=[[r['market'], r['code'], int(r['date'])] for r in inserts + updates],
        historical_flags_block_updates=False)
    return inserts, updates


def valid_latest(row):
    try:
        require_effective(row, delta=True)
        fields = PRICE_FIELDS + CAPITAL_FIELDS
        return (all(type(row[f]) in (int, float) and math.isfinite(row[f]) and row[f] >= 0 for f in fields)
                and row['freeCount'] <= row['totalCount'])
    except (ValueError, TypeError, KeyError):
        return False
