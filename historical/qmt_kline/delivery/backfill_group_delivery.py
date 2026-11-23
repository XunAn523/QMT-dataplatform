"""Bounded same-day delivery composition for the opt-in grouped stream worker."""
from pathlib import Path

import pandas as pd

from ..collection import backfill_flow_state as flow
from ..contracts.common import EXPECTED_ROUTES, read_json, sha256_file
from ..contracts.parquet_backend import PyArrowParquetBackend
from .delivery_v2 import build_delivery_v3_from_frames, canonical_universe_sha256, validate_delivery_v3


def prepare_group(deliveries, output_root, *, frozen_plan, backend=None):
    """Compose 2..10 already-reviewed single-symbol deliveries without changing rows.

    This emits a group delivery, not per-task ACKs. Originals remain untouched.
    Group provenance binds every original manifest and source report hash.
    """
    plan = flow.validate_plan(frozen_plan)
    paths = [Path(p) for p in deliveries]
    if any(p.is_symlink() or '.partial' in p.name for p in paths):
        raise ValueError('final regular delivery directories required')
    roots = [p.resolve(strict=True) for p in paths]
    if not 2 <= len(roots) <= 10 or len(set(roots)) != len(roots):
        raise ValueError('group requires 2..10 distinct deliveries')
    backend = backend or PyArrowParquetBackend()
    members, manifests = [], {}
    total_bytes = total_rows = 0
    for root in roots:
        validate_delivery_v3(root, backend=backend, expected_task_kind='BACKFILL')
        manifest = read_json(root/'manifest.json')
        universe = read_json(root/'universe.json')
        if len(universe['symbols']) != 1:
            raise ValueError('group members must be single-symbol deliveries')
        symbol, day = universe['symbols'][0], manifest['target_trade_date']
        if not flow.contains_task(plan, {'symbol': symbol, 'date': day}):
            raise ValueError('group member outside frozen plan')
        total_bytes += manifest['byte_count']
        total_rows += manifest['row_count']
        if total_bytes > 64 * 1024**2 or total_rows > 100000:
            raise ValueError('group exceeds bounded payload budget')
        if symbol in manifests:
            raise ValueError('duplicate group symbol')
        manifests[symbol] = (root, manifest)
        members.append({'symbol': symbol, 'date': day, 'run_id': manifest['run_id'],
                        'manifest_sha256': sha256_file(root/'manifest.json'),
                        'report_sha256': manifest['source_manifest_sha256'],
                        'collection_completed_at': manifest['collection_completed_at']})
    if len({m['date'] for m in members}) != 1:
        raise ValueError('group must contain exactly one trading date')
    members.sort(key=lambda m: m['symbol'])
    descriptor = {'contract': 'backfill_group_candidate_v1', 'plan_sha256': flow.canonical(plan),
                  'members': members}
    digest = flow.canonical(descriptor)
    day = members[0]['date']
    run_id = 'backfill_' + day + '_' + digest[:16]
    output_root = Path(output_root).resolve()
    evidence = output_root/'groups'/(run_id+'.json')
    if evidence.exists() and read_json(evidence) != descriptor:
        raise ValueError('group provenance changed')
    flow.save(evidence, descriptor)
    ready = output_root/'ready'/run_id
    if ready.exists():
        validate_delivery_v3(ready, backend=backend, expected_task_kind='BACKFILL')
        if read_json(ready/'manifest.json')['source_manifest_sha256'] != digest:
            raise ValueError('group delivery identity changed')
        return ready
    from .backfill_delivery_recovery import recover_staging
    recovered = recover_staging(output_root, run_id, digest, backend)
    if recovered is not None:
        return recovered
    frames = {route: [] for route in EXPECTED_ROUTES}
    for member in members:
        root, manifest = manifests[member['symbol']]
        for entry in manifest['files']:
            path = root/entry['file']
            if sha256_file(path) != entry['sha256']:
                raise ValueError('group source payload changed')
            frames[(entry['period'], entry['adjustment'])].append(backend.read(path))
    frames = {route: pd.concat(parts, ignore_index=True) for route, parts in frames.items()}
    symbols = [m['symbol'] for m in members]
    universe_sha = canonical_universe_sha256(symbols)
    # End of the group acquisition, never conversion wall-clock time. Individual
    # source timestamps remain in the descriptor for later per-task receipts.
    collected = max(m['collection_completed_at'] for m in members)
    source = {'run_id': run_id, 'target_trade_date': day, 'collection_completed_at': collected,
              'universe_count': len(symbols), 'universe_sha256': universe_sha, 'acceptance_smoke': False,
              'routes': [{'period': p, 'adjustment': a, 'empty_symbols': [], 'missing_symbols': []}
                         for p, a in sorted(EXPECTED_ROUTES)]}
    universe = {'source': 'backfill', 'sources': [{'name': 'BACKFILL_SYMBOLS', 'count': len(symbols)}],
                'symbols': symbols, 'selected_count': len(symbols), 'sha256': universe_sha,
                'generated_at': collected, 'acceptance_smoke': False}
    return build_delivery_v3_from_frames(
        frames=frames, source_manifest=source, source_manifest_sha256=digest,
        source_universe=universe, delivery_root=output_root, backend=backend,
        source_format='reviewed_single_day_group_candidate', task_kind='BACKFILL')
