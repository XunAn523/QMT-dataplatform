"""Recheck a cached snapshot against production and publish an immutable coverage ACK."""
import argparse
import json
from pathlib import Path
import re

from historical.hikyuu.ingest.inspect_terminal_cache_target import compare_cache, auth_and_db
from historical.hikyuu.ingest.terminal_cache_ack import make_ack, write_ack
from historical.hikyuu.ingest.terminal_minute_ack import validate_ack as validate_chunk_ack
from historical.hikyuu.ingest.terminal_minute_cache_bundle import load_cache_bundle
from historical.hikyuu.ingest.terminal_minute_chunk_bundle import load_chunk

BASE = Path('/data/projects/test_home/deliveries/historical')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', type=Path, required=True)
    parser.add_argument('--bundle-sha256', required=True)
    args = parser.parse_args()
    if not re.fullmatch(r'[0-9a-f]{64}', args.bundle_sha256):
        raise ValueError('Invalid cache snapshot hash')
    folder = args.sample.resolve(strict=True)
    expected = BASE / 'hikyuu_terminal_samples' / ('sample_' + args.bundle_sha256[:24])
    if folder != expected or expected.is_symlink():
        raise ValueError('Unexpected cache evidence location')
    snapshot, rows = load_cache_bundle(folder, args.bundle_sha256)
    if snapshot.get('code') != '600519.SH':
        raise ValueError('Probe limited to previously reviewed stock')
    chunk_hash = snapshot['bundle_sha256']
    chunk_dir = BASE / 'hikyuu_terminal_samples' / ('sample_' + chunk_hash[:24])
    chunk, _, confirmed = load_chunk(chunk_dir, chunk_hash)
    if chunk['code'] != snapshot['code']:
        raise ValueError('Source chunk and cache identities differ')
    source_ack = BASE / 'hikyuu_terminal_acks' / (chunk_hash + '.json')
    if source_ack.is_symlink() or not source_ack.is_file():
        raise ValueError('Source batch ACK is missing')
    validate_chunk_ack(json.loads(source_ack.read_text()), chunk_hash, chunk['code'],
                       chunk['start'], chunk['end'], len(confirmed))
    _, db = auth_and_db()
    comparison = compare_cache(db, snapshot['code'], rows)
    ack = make_ack(args.bundle_sha256, snapshot, comparison)
    ack_root = BASE / 'hikyuu_terminal_cache_acks'
    if ack_root.parent.resolve() != ack_root.parent or ack_root.is_symlink():
        raise ValueError('Unexpected cache ACK path')
    path = write_ack(ack_root, ack)
    print(json.dumps(dict(status='CACHE_ROWS_VERIFIED_ACK_PUBLISHED', production_writes=False,
        cache_deleted=False, code=snapshot['code'], rows=len(rows), ack_path=str(path)), ensure_ascii=False))


if __name__ == '__main__':
    main()
