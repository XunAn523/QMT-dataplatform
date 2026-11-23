"""Deduplicated delivery for reference-only weight review events."""
import re
import hashlib
import json
from hikyuu_daily_incremental import CONTROL, durable_json
from hikyuu_daily_wecom import credential_webhook, send_wecom, message_for
import weight_review_ledger as ledger
from sync_hikyuu_daily_reference_updates import writer_lock

FAILURE_STATE = CONTROL / 'reference-only-notification-failure.json'


def notify_failure(result, *, environ=None, sender=send_wecom):
    """Deduplicate the same ongoing task failure; preserve uncertain delivery."""
    identity = json.dumps({
        'status': result.get('status'),
        'error_type': result.get('error_type'),
        'error_sha256': hashlib.sha256(str(result.get('error', '')).encode()).hexdigest(),
        'production_writes': result.get('production_writes'),
    }, sort_keys=True).encode()
    signature = hashlib.sha256(identity).hexdigest()
    with writer_lock():
        previous = json.loads(FAILURE_STATE.read_text(encoding='utf-8')) if FAILURE_STATE.exists() else None
        if previous is not None and (not isinstance(previous, dict)
                or previous.get('delivery_status') not in ('SENDING_UNCERTAIN', 'SENT')):
            raise ValueError('Unknown failure notification state')
        if previous and previous['delivery_status'] == 'SENDING_UNCERTAIN':
            return dict(status='UNCERTAIN_REQUIRES_REVIEW')
        if previous and previous.get('signature') == signature and not previous.get('resolved_at'):
            return dict(status='UNCHANGED_ALREADY_NOTIFIED')
        webhook = credential_webhook(environ)
        if not webhook:
            return dict(status='NOT_CONFIGURED')
        state = dict(signature=signature, delivery_status='SENDING_UNCERTAIN',
                     attempted_at=ledger.now(), resolved_at=None)
        durable_json(FAILURE_STATE, state)
        try:
            sender(webhook, message_for(result))
        except Exception as exc:
            return dict(status='UNCERTAIN_REQUIRES_REVIEW', error_type=type(exc).__name__)
        state.update(delivery_status='SENT', delivered_at=ledger.now())
        durable_json(FAILURE_STATE, state)
        return dict(status='SENT')


def mark_failure_recovered():
    """End an outage episode; a later recurrence is a new notification."""
    with writer_lock():
        if not FAILURE_STATE.exists():
            return False
        state = json.loads(FAILURE_STATE.read_text(encoding='utf-8'))
        if not isinstance(state, dict) or state.get('delivery_status') not in ('SENDING_UNCERTAIN', 'SENT'):
            raise ValueError('Unknown failure notification state')
        if not state.get('resolved_at'):
            state['resolved_at'] = ledger.now()
            durable_json(FAILURE_STATE, state)
        return state['delivery_status'] == 'SENDING_UNCERTAIN'


def notify_pending(*, environ=None, sender=send_wecom):
    """Persist send intent before delivery; never automatically replay uncertainty."""
    with writer_lock():
        state = ledger.load()
        events = state['change_events']
        allowed = {'NOT_SENT', 'SENDING_UNCERTAIN', 'SENT'}
        if any(not isinstance(event, dict) or event.get('delivery_status') not in allowed
               or event.get('kind') != 'WEIGHT_REVIEW_CHANGED'
               for event in events.values()):
            raise ValueError('Unknown review notification state')
        pending = [(key, events[key]) for key in sorted(events)
                   if events[key]['delivery_status'] == 'NOT_SENT']
        uncertain = sum(event['delivery_status'] == 'SENDING_UNCERTAIN' for event in events.values())
        if not pending:
            return dict(status='UNCERTAIN_REQUIRES_REVIEW' if uncertain else 'NO_NEW_EVENTS',
                        pending=0, uncertain=uncertain)
        webhook = credential_webhook(environ)
        if not webhook:
            return dict(status='NOT_CONFIGURED', pending=len(pending), uncertain=uncertain)

        # Each event is represented at most once, even if the process stops
        # after the server accepted a message but before acknowledging it.
        lines = ['【Hikyuu 非行情日增】', f'权息待审变化：{len(pending)} 项']
        symbols = set()
        for _, event in pending:
            symbol = event.get('symbol') or []
            if (not isinstance(symbol, list) or len(symbol) != 2
                    or symbol[0] not in ('SH', 'SZ', 'BJ')
                    or not isinstance(symbol[1], str) or not re.fullmatch(r'[0-9]{6}', symbol[1])):
                raise ValueError('Invalid review event identity')
            symbols.add('{}.{}'.format(symbol[0], symbol[1]))
        for symbol in sorted(symbols)[:20]:
            lines.append(symbol)
        if len(symbols) > 20:
            lines.append('其余 {} 只证券请查看权息审核台账'.format(len(symbols) - 20))
        lines.append('原始证据与待审状态保存在服务器权息审核台账。')
        stamp = ledger.now()
        for _, event in pending:
            event.update(delivery_status='SENDING_UNCERTAIN', delivery_attempted_at=stamp)
        ledger.save(state)
        try:
            sender(webhook, '\n'.join(lines))
        except Exception as exc:
            return dict(status='UNCERTAIN_REQUIRES_REVIEW', pending=0,
                        uncertain=uncertain + len(pending), error_type=type(exc).__name__)
        for _, event in pending:
            event.update(delivery_status='SENT', delivered_at=ledger.now())
        ledger.save(state)
        return dict(status='SENT', sent=len(pending), uncertain=uncertain)
