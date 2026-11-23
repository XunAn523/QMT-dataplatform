"""Explicit real SFTP/PostgreSQL acceptance using only synthetic accounts."""
import argparse
from dataclasses import replace
from datetime import datetime
import json
import os
from pathlib import Path
import shlex
import uuid

from .acceptance_fixture import ACCOUNTS, build_fixture
from ..delivery.windows_daily_poll import poll_once
from ..delivery.windows_sftp_sender import config_from_environment, connect_sftp, publish_item
from ..delivery.sftp_transport import TradeRecordsSftpPublisher
from ..delivery.windows_ack_receiver import receive_available_acks
from ..delivery.windows_daily_pipeline import bounded_cycle

REPO = Path(__file__).resolve().parents[3]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--confirm', choices=['SYNTHETIC_ISOLATED_E2E'], required=True)
    parser.parse_args()
    now = datetime.now().astimezone()
    token = 'e2e_' + now.strftime('%Y%m%dT%H%M%S') + '_' + uuid.uuid4().hex[:8]
    local = REPO / 'artifacts/historical/qmt_trade_records/evidence/isolated_e2e' / token
    remote = '/data/projects/test_home/acceptance/historical/qmt_trade_records/' + token
    local.mkdir(parents=True, exist_ok=False)
    config = replace(config_from_environment(os.environ), remote_root=remote + '/incoming')
    evidence = {'token': token, 'local_root': str(local), 'remote_root': remote,
                'test_database': 'qmt_tr_test_' + token, 'synthetic_only': True,
                'status': 'STARTED'}
    report_file = local / 'report.json'
    report_file.write_text(json.dumps(evidence, indent=2), encoding='utf-8')
    build_fixture(local, now)
    date = now.strftime('%Y%m%d')
    snapshot = poll_once(local / 'source', local / 'queue', ACCOUNTS, date, deadline_passed=False)
    if snapshot['counts']['READY'] != 4:
        raise ValueError('Not all synthetic accounts READY')
    # Upload twice to test immutable remote-publication replay, then the normal sender.
    ssh, sftp = connect_sftp(config)
    try:
        publisher = TradeRecordsSftpPublisher(sftp, config.remote_root)
        for item in snapshot['accounts']:
            queue = Path(item['queue_path'])
            first = publisher.publish_queue_item(queue)
            if publisher.publish_queue_item(queue) != first:
                raise ValueError('SFTP replay failed')
    finally:
        sftp.close()
        ssh.close()
    evidence['deliveries'] = [publish_item(local / 'queue', Path(item['queue_path']), config)
                              for item in snapshot['accounts']]
    ssh, sftp = connect_sftp(config)
    sftp.close()
    try:
        command = '/data/projects/test_home/data-platform/historical/qmt_trade_records/.venv-linux/bin/python - ' + shlex.quote(token)
        stdin, stdout, stderr = ssh.exec_command(command, timeout=90)
        stdin.write((REPO / 'deploy/historical/qmt_trade_records/linux/acceptance_import.py').read_text(encoding='utf-8'))
        stdin.flush()
        stdin.channel.shutdown_write()
        output = stdout.read().decode('utf-8')
        stderr.read()  # Do not emit potential connection diagnostics containing credentials.
        if stdout.channel.recv_exit_status():
            raise RuntimeError('Remote acceptance failed; retained isolated evidence: ' + token)
        evidence['database_result'] = json.loads(output)
    finally:
        ssh.close()
    evidence['acks'] = receive_available_acks(local / 'queue', config, remote + '/acks')
    if len(evidence['acks']['results']) != 4 or any(
        item['status'] != 'ACKNOWLEDGED' for item in evidence['acks']['results']
    ):
        raise ValueError('Not all synthetic accounts acknowledged')
    repeat = poll_once(local / 'source', local / 'queue', ACCOUNTS, date, deadline_passed=False)
    if any(item['queue_status'] != 'ALREADY_ACKNOWLEDGED' for item in repeat['accounts']):
        raise ValueError('Acknowledged batch was requeued')
    evidence['bounded_cycle'] = bounded_cycle(local / 'source', local / 'queue', ACCOUNTS,
        date, deadline_passed=False, config=config, remote_ack_root=remote + '/acks')
    if evidence['bounded_cycle'].get('monitor_published') is not True:
        raise ValueError('Independent monitor snapshot was not published')
    evidence['status'] = 'ISOLATED_E2E_PASS'
    report_file.write_text(json.dumps(evidence, indent=2, ensure_ascii=False), encoding='utf-8')
    print(json.dumps({'status': evidence['status'], 'report': str(report_file),
                      'test_database': evidence['test_database'], 'acknowledged': 4}))


if __name__ == '__main__':
    main()
