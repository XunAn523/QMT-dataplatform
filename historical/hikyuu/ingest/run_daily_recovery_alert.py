"""Report a fail-closed Windows recovery without exposing credentials."""
import argparse
from datetime import date
import json
import os
from pathlib import Path

from historical.hikyuu.ingest.daily_automation import _definitely_not_sent
from historical.hikyuu.ingest.daily_scratch_publication import _save
from historical.qmt_kline.operations.automation_observability import send_wecom


ALERTS = frozenset(('BLOCKED', 'REQUIRES_REVIEW', 'INVALID_OR_DIFFERENT_STATE',
                    'PROCESS_UNINSPECTABLE', 'FAILED_WITHOUT_JOURNAL', 'ERROR'))


def notify(root, day, status, webhook, sender=send_wecom):
    if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day or status not in ALERTS:
        raise ValueError('Invalid recovery alert identity')
    if not webhook:
        return 'UNCONFIGURED'
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    if root.is_symlink():
        raise ValueError('Invalid recovery alert directory')
    path = root / (day + '-' + status + '.json')
    if path.is_symlink():
        raise ValueError('Invalid recovery alert state')
    previous = json.loads(path.read_bytes()) if path.exists() else {}
    if previous and (previous.get('trade_day'), previous.get('status')) != (day, status):
        raise ValueError('Recovery alert identity differs')
    attempts = previous.get('attempts', 0)
    if type(attempts) is not int or not 0 <= attempts <= 3:
        raise ValueError('Invalid recovery alert attempts')
    if previous and (previous.get('notification') != 'NOT_SENT_RETRYABLE' or attempts >= 3):
        return previous.get('notification', 'UNKNOWN')
    result = dict(trade_day=day, status=status, notification='SENDING', attempts=attempts+1)
    _save(path, result)  # A crash here must never silently resend an uncertain alert.
    try:
        sender(webhook, 'Hikyuu ' + day + ' Windows 日增自动恢复暂停：' + status + '，请查看恢复日志和回执。')
        result['notification'] = 'SENT'
    except Exception as exc:
        result['notification'] = 'NOT_SENT_RETRYABLE' if _definitely_not_sent(exc) else 'SEND_FAILED_OR_UNKNOWN'
        result['error_type'] = type(exc).__name__
    _save(path, result)
    return result['notification']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--trade-day', required=True)
    parser.add_argument('--status', required=True, choices=sorted(ALERTS))
    args = parser.parse_args()
    root = Path.cwd() / 'artifacts/historical/hikyuu/automatic_daily_recovery/alerts'
    result = notify(root, args.trade_day, args.status, os.environ.get('QMT_WECOM_WEBHOOK_URL', ''))
    print(json.dumps(dict(status='WINDOWS_RECOVERY_ALERT', notification=result)), flush=True)


if __name__ == '__main__':
    main()
