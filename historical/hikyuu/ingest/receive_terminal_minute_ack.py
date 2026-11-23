"""Verify a production ACK against the exact locally sealed minute chunk."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import posixpath
import socket
import stat
import uuid

from historical.hikyuu.ingest.terminal_minute_ack import validate_ack
from historical.hikyuu.ingest.terminal_minute_chunk_bundle import bundle_files


def verify_ack(manifest_path, upload_path, ack_bytes):
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    upload = json.loads(upload_path.read_text(encoding='utf-8'))
    files = bundle_files(manifest_path)
    bundle_hash = hashlib.sha256(files['bundle.json']).hexdigest()
    if upload.get('status') != 'SAMPLE_SFTP_VERIFIED_NOT_IMPORTED' or upload.get('bundle_sha256') != bundle_hash:
        raise ValueError('Local delivery receipt does not match current chunk')
    envelope = json.loads(ack_bytes)
    body = validate_ack(envelope, bundle_hash, manifest['code'], manifest['start'],
                        manifest['end'], manifest['source_rows'])
    return dict(status='ACK_RECEIVED_AND_VERIFIED', code=manifest['code'],
        start=manifest['start'], end=manifest['end'], bundle_sha256=bundle_hash,
        source_rows=manifest['source_rows'], server_ack=body,
        cache_deleted=False, export_deleted=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--upload-receipt', type=Path, required=True)
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run on designated Windows host')
    manifest_path = args.manifest.resolve(strict=True)
    upload_path = args.upload_receipt.resolve(strict=True)
    if upload_path.parent != manifest_path.parent:
        raise ValueError('Receipt must belong to this chunk directory')
    upload = json.loads(upload_path.read_text(encoding='utf-8'))
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp, _redact
    config = config_from_environment(os.environ)
    if posixpath.basename(config.remote_root) != 'qmt_kline':
        raise ValueError('Unexpected SFTP root')
    digest = upload.get('bundle_sha256', '')
    if len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest):
        raise ValueError('Invalid upload digest')
    path = posixpath.join(posixpath.dirname(config.remote_root), 'hikyuu_terminal_acks', digest + '.json')
    ssh = sftp = None
    try:
        ssh, sftp = connect_sftp(config)
        info = sftp.lstat(path)
        if not stat.S_ISREG(info.st_mode) or info.st_size > 65536:
            raise ValueError('Unexpected server ACK file')
        with sftp.open(path, 'rb') as stream:
            data = stream.read(65537)
        report = verify_ack(manifest_path, upload_path, data)
        destination = manifest_path.parent / ('ack-' + uuid.uuid4().hex + '.json')
        with destination.open('x', encoding='utf-8') as stream:
            json.dump(report, stream, ensure_ascii=False, indent=2)
        print(json.dumps(dict(status=report['status'], code=report['code'],
            source_rows=report['source_rows'], cache_deleted=False, report=str(destination)), ensure_ascii=False))
    except Exception as exc:
        raise SystemExit(_redact(type(exc).__name__ + ': ' + str(exc), config)) from None
    finally:
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()


if __name__ == '__main__':
    main()
