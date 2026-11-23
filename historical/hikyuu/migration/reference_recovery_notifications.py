"""Deduplicate WeCom messages for verified reference recovery events."""
import hashlib
import json
from pathlib import Path
import re

from hikyuu_daily_incremental import CONTROL, durable_json
from hikyuu_daily_wecom import credential_webhook, send_wecom
from sync_hikyuu_daily_reference_updates import writer_lock


def notify_recovery(stage, result, *, environ=None, sender=send_wecom):
    if stage not in ('directory', 'reference'):
        raise ValueError('Unknown reference recovery stage')
    completed = result.get('completed_recovery') or result
    if stage == 'directory':
        if completed.get('status') != 'DIRECTORY_RETRY_VERIFIED':
            return dict(status='NO_RECOVERY_EVENT')
        origin = completed.get('original_report_directory')
        if not isinstance(origin, str) or not origin:
            raise ValueError('Directory recovery has no evidence identity')
        event_id = hashlib.sha256(origin.encode('utf-8')).hexdigest()
        lines = ['【Hikyuu 非行情补偿】', '证券目录补偿已核验',
                 '新增证券：{}'.format(int(completed.get('inserted_rows', 0))),
                 '此前遗漏的行情仍需补采。']
    else:
        if (completed.get('status') != 'HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED'
                or completed.get('retry_exhausted')):
            return dict(status='NO_RECOVERY_EVENT')
        event_id = completed.get('recovery_id')
        if not isinstance(event_id, str) or not re.fullmatch(r'[0-9a-f]{64}', event_id):
            return dict(status='NO_RECOVERY_EVENT')
        scope = completed.get('reference_scope', result.get('reference_scope'))
        label = {'finance':'财务补偿已核验', 'weight':'权息补偿已核验'}.get(scope, '财务和权息补偿已核验')
        lines = ['【Hikyuu 非行情补偿】', label,
                 '财务新增 {} / 更新 {}'.format(int(completed.get('finance_inserted_rows', 0)),
                                             int(completed.get('finance_updated_rows', 0))),
                 '权息新增 {} / 更新 {}'.format(int(completed.get('weight_inserted_rows', 0)),
                                             int(completed.get('weight_updated_rows', 0)))]
    webhook = credential_webhook(environ)
    if not webhook:
        return dict(status='NOT_CONFIGURED')
    root = CONTROL / 'reference-recovery-notifications'
    if root.is_symlink():
        raise ValueError('Invalid notification directory')
    root.mkdir(parents=True, exist_ok=True)
    path = root / (stage + '-' + event_id + '.json')
    if path.is_symlink():
        raise ValueError('Invalid notification state path')
    with writer_lock():
        if path.exists():
            previous = json.loads(path.read_text(encoding='utf-8'))
            if previous.get('status') == 'SENT':
                return dict(status='ALREADY_SENT')
            if previous.get('status') == 'SENDING_UNCERTAIN':
                return dict(status='SEND_UNCERTAIN')
            raise ValueError('Invalid reference recovery notification state')
        durable_json(path, dict(status='SENDING_UNCERTAIN', stage=stage, event_id=event_id))
        try:
            sender(webhook, '\n'.join(lines))
        except Exception as exc:
            return dict(status='SEND_UNCERTAIN', error_type=type(exc).__name__)
        durable_json(path, dict(status='SENT', stage=stage, event_id=event_id))
        return dict(status='SENT')
