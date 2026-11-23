"""Offline review of one sealed collector shard; no WS, SDK or production IO."""
import argparse
import base64
from collections import Counter
from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path

from realtime.split_runtime.book_reference import assess_book_quality
from scripts.verify.audit_acceptance_capture import EvidenceError, bounded_json
from scripts.verify.monitor_split_trading_day import ORIGINALS, ROUTES, BudgetStop, category, validate_profile

MAX_COMPRESSED = 64 * 1024**2
MAX_LOGICAL = 512 * 1024**2
MAX_ROWS = 200_000
MAX_LINE = 4 * 1024**2
MAX_WIRE = 2 * 1024**2


def small_json(path, limit):
    if path.is_symlink():
        raise EvidenceError('metadata_symlink')
    with path.open('rb') as stream:
        body = stream.read(limit + 1)
    if len(body) > limit:
        raise EvidenceError('metadata_budget')
    value = bounded_json(body)
    if not isinstance(value, dict):
        raise EvidenceError('metadata_object_required')
    return body, value


def review_shard(root, profile_path, shard):
    root, profile_path = Path(root), Path(profile_path)
    if root.is_symlink() or type(shard) is not int or not 1 <= shard <= 512:
        raise EvidenceError('invalid_capture_scope')
    profile_bytes, profile = small_json(profile_path, 128 * 1024)
    validate_profile(profile)
    _, started = small_json(root/'started.json', 64 * 1024)
    if (started.get('run_id') != root.name
            or started.get('profile_sha256') != hashlib.sha256(profile_bytes).hexdigest()):
        raise EvidenceError('run_profile_identity_mismatch')
    manifest_path = root/'manifest.jsonl'
    if manifest_path.is_symlink():
        raise EvidenceError('manifest_symlink')
    with manifest_path.open('rb') as stream:
        manifest_bytes = stream.read(512 * 1024 + 1)
    if len(manifest_bytes) > 512 * 1024:
        raise EvidenceError('manifest_budget')
    matches = [bounded_json(line) for line in manifest_bytes.splitlines()]
    if any(not isinstance(row, dict) for row in matches):
        raise EvidenceError('manifest_objects_required')
    matches = [row for row in matches if row.get('shard') == shard]
    if len(matches) != 1:
        raise EvidenceError('one_sealed_manifest_entry_required')
    entry = matches[0]
    capture = root/('capture-%04d.jsonl.gz' % shard)
    if capture.is_symlink() or not capture.is_file():
        raise EvidenceError('capture_file_required')
    before = capture.stat()
    if not 0 < before.st_size <= MAX_COMPRESSED or entry.get('bytes') != before.st_size:
        raise EvidenceError('compressed_size_or_budget')
    with capture.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    if entry.get('sha256') != digest or entry.get('compression') != 'gzip':
        raise EvidenceError('sealed_shard_hash_or_compression')

    counts = Counter(); quality = Counter(); classes = Counter(); reasons = Counter(); generations = Counter()
    class_reasons = Counter(); examples = {}; first = last = None
    logical = rows = frames = contract_failures = reason_overflow = 0
    with gzip.open(capture, 'rb') as stream:
        while line := stream.readline(MAX_LINE + 1):
            rows += 1; logical += len(line)
            if len(line) > MAX_LINE or rows > MAX_ROWS or logical > MAX_LOGICAL:
                raise EvidenceError('expanded_shard_budget')
            row = bounded_json(line)
            if not isinstance(row, dict):
                raise EvidenceError('capture_row_object_required')
            if row.get('kind') != 'frame':
                continue
            if row.get('capture_shard') != shard:
                raise EvidenceError('mixed_shard_identity')
            wire = base64.b64decode(row['frame_b64'], validate=True)
            if (not 0 < len(wire) <= MAX_WIRE or len(wire) != row.get('wire_length')
                    or hashlib.sha256(wire).hexdigest() != row.get('sha256')):
                raise EvidenceError('wire_hash_length_or_budget')
            frames += 1
            received = row.get('recv_wall_ns')
            if type(received) is not int or received <= 0:
                raise EvidenceError('receive_time_required')
            first = received if first is None else min(first, received)
            last = received if last is None else max(last, received)
            route = row.get('route')
            if route not in set(ROUTES) | set(ORIGINALS):
                raise EvidenceError('unexpected_capture_route')
            try:
                if row.get('wire_type') != 'text':
                    raise ValueError('expected_text')
                event = bounded_json(wire)
                if not isinstance(event, dict):
                    raise ValueError('business_envelope_object_required')
                lane = 'l2' if '/l2/' in route or route == '/ws/l2-book' else 'l1'
                day = profile['trade_date']
                start = datetime.fromisoformat(day + ('T13:00:00+08:00' if profile.get('plan') == 'afternoon'
                                                     else 'T09:15:00+08:00'))
                label, _ = category(route, event, day, profile['subscriptions'][lane],
                                    window_start_ns=int(start.timestamp()) * 10**9)
                counts[route + ':' + label] += 1
            except (ValueError, TypeError, KeyError, RuntimeError, BudgetStop):
                contract_failures += 1
                counts[route + ':contract_failure'] += 1
                continue
            if event.get('event_type', event.get('type')) != 'l2.book':
                continue
            assessment = assess_book_quality(event.get('payload'))
            generations[assessment['generation_status']] += 1
            name = assessment['classification']
            classes[name] += 1
            quality[assessment['wire_quality'] or 'INVALID'] += 1
            examples.setdefault(name, dict(shard=shard, byte_offset=row.get('byte_offset'),
                                           frame_index=row.get('index')))
            for reason, reason_class in assessment['reason_classes'].items():
                if reason in reasons or len(reasons) < 64:
                    reasons[reason] += 1
                else:
                    reason_overflow += 1
                class_reasons[reason_class] += 1
    after = capture.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise EvidenceError('sealed_capture_changed_during_review')
    if logical != entry.get('logical_bytes'):
        raise EvidenceError('logical_size_mismatch')
    code = {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in {
        'reviewer': Path(__file__),
        'time_classifier': Path(__file__).with_name('monitor_split_trading_day.py'),
        'quality_assessment': Path(__file__).parents[2]/'realtime/split_runtime/book_reference.py',
    }.items()}
    generation_ok=bool(sum(generations.values())) and not generations['FAIL'] and not counts['/ws/l2-book:contract_failure']
    return dict(schema='split-capture-shard-review.v2', reviewed_at=datetime.now(timezone.utc).isoformat(),
        run_id=started['run_id'], capture_root=str(root.resolve()), trade_date=profile['trade_date'],
        source_shard=entry, profile_sha256=started['profile_sha256'], reviewer_sha256=code,
        integrity='HASHES_VERIFIED', market_acceptance='UNVERIFIED', g00_unlocked=False,
        time_classification='source-state-time.v2', frame_count=frames, contract_failure_frames=contract_failures,
        first_received_ns=first, last_received_ns=last, counts=dict(counts),
        book_quality=dict(quality), book_assessments=dict(classes),
        book_generation=dict(generations),book_generation_acceptance='PASS' if generation_ok else 'FAIL',
        book_market_verification_required=False,latency_acceptance='NOT_EVALUATED_BY_SHARD_REVIEW',
        l2_acceptance='PENDING_LATENCY' if generation_ok else 'FAIL',
        quality_reasons=dict(reasons), quality_reason_classes=dict(class_reasons),
        quality_reason_overflow=reason_overflow, example_locations=examples)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--capture-root', type=Path, required=True)
    parser.add_argument('--profile', type=Path, required=True)
    parser.add_argument('--shard', type=int, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.output.exists() or args.output.resolve().parent == args.capture_root.resolve():
            raise EvidenceError('new_output_outside_original_capture_required')
        result = review_shard(args.capture_root, args.profile, args.shard)
        with args.output.open('x', encoding='utf8') as stream:
            json.dump(result, stream, ensure_ascii=True, indent=2)
        print(json.dumps(dict(output=str(args.output), integrity=result['integrity'],
                              frame_count=result['frame_count'], book_assessments=result['book_assessments'])))
        return 0
    except (OSError, EOFError, ValueError, TypeError, KeyError):
        # Original frame contents and arbitrary decoder messages stay local.
        print(json.dumps(dict(integrity='FAIL', market_acceptance='UNVERIFIED')))
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
