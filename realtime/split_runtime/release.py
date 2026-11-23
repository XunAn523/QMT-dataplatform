"""Prepare a reviewable local release bundle; this command never deploys or pushes."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
from copy import deepcopy
from datetime import datetime, timezone

from realtime.split_runtime.infra import encode

ROUTES = ('/ws/quote', '/ws/poller/l2/quote', '/ws/poller/l2/order',
          '/ws/poller/l2/transaction', '/ws/l2-book', '/ws/bars',
          '/api/v1/realtime/subscriptions', '/api/v1/quote/realtime', '/api/v1/quote/realtime/batch',
          '/api/v1/realtime/bars/history')


def patch_ingress(text, *, port):
    """Change only exact known WS locations, preserving every other directive.

    Refuse regex/combined/ambiguous locations rather than guessing an ingress.
    The caller saves exact original bytes and validates the result with nginx -t.
    """
    if type(port) is not int or not 1024 <= port <= 65535:
        raise ValueError('invalid candidate port')
    result = text
    for route in ROUTES:
        pattern = re.compile(r'(?m)^[ \t]*location\s+=\s+' + re.escape(route) + r'\s*\{')
        matches = list(pattern.finditer(result))
        if len(matches) != 1:
            raise ValueError('exactly one explicit location required for ' + route)
        match = matches[0]
        index, depth = match.end(), 1
        # Existing route blocks must be flat; nested/quoted braces require manual review.
        end = result.find('}', index)
        if end < 0 or '{' in result[index:end]:
            raise ValueError('complex location requires explicit ingress adaptation')
        block = result[index:end]
        passes = list(re.finditer(r'(?m)^([ \t]*)proxy_pass\s+http://[A-Za-z0-9_.:-]+\s*;', block))
        if len(passes) != 1:
            raise ValueError('one simple HTTP upstream required')
        proxy = passes[0]
        replacement = proxy.group(1) + f'proxy_pass http://127.0.0.1:{port};'
        block = block[:proxy.start()] + replacement + block[proxy.end():]
        result = result[:index] + block + result[end:]
    return result


def adapt_stable_ingress(text, *, port, expected_sha256):
    """Adapt the reviewed stable 26001 layout, without splitting its raw-history rule.

    Exact HTTP locations inherit their full former location body. Unknown layout,
    nested locations, or a changed snapshot refuse generation for manual review.
    """
    if sha256(text.encode()).hexdigest() != expected_sha256:
        raise ValueError('ingress snapshot changed')
    if type(port) is not int or not 1024 <= port <= 65535:
        raise ValueError('invalid candidate port')
    combined = '~ ^/api/v1/realtime/(raw/(replay|locate)|bars/history)$'
    ws = ROUTES[:6]
    expected = {'= ' + route for route in (*ws, '/ws/raw', '/ws/factor')} | {'/', combined}
    def blocks(value):
        result = {}
        for match in re.finditer(r'(?m)^([ \t]*)location\s+([^{}\n]+?)\s*\{', value):
            header = ' '.join(match[2].split())
            end = value.find('}', match.end())
            if header in result or end < 0 or '{' in value[match.end():end]:
                raise ValueError('ambiguous or nested ingress location')
            result[header] = (match.start(), match.end(), end, match[1], value[match.end():end])
        if set(result) != expected:
            raise ValueError('unreviewed stable ingress layout')
        return result
    original = blocks(text)
    def upstream(body):
        pattern = re.compile(r'(?m)^([ \t]*)proxy_pass\s+http://[A-Za-z0-9_.:-]+\s*;')
        if len(list(pattern.finditer(body))) != 1:
            raise ValueError('one simple HTTP upstream required')
        return pattern.sub(lambda m: m[1] + f'proxy_pass http://127.0.0.1:{port};', body)
    result = text
    for _, start, end, _, body in sorted((original['= ' + route] for route in ws), reverse=True):
        result = result[:start] + upstream(body) + result[end:]
    current = blocks(result)
    inserted = []
    for route in ROUTES[6:]:
        _, _, _, indent, body = current[combined if route.endswith('/bars/history') else '/']
        inserted.append(indent + 'location = ' + route + ' {' + upstream(body) + '}\n\n')
    position = current['/'][0]
    return result[:position] + ''.join(inserted) + result[position:]


def make_source_plan(previous, profile):
    from realtime.poller_owner.replay_callback_adapter import subscription_config_hash, validate_subscription_parity_manifest
    if validate_subscription_parity_manifest(previous):
        raise ValueError('invalid verified source manifest')
    document = deepcopy(previous)
    lanes = {entry['lane']: entry for entry in document['subscriptions']}
    if set(lanes) != {'l1tick', 'l2quote', 'l2order', 'l2transaction'}:
        raise ValueError('unexpected source lane set')
    expected_l1, expected_l2 = set(profile['l1_symbols']), set(profile['l2_symbols'])
    if (set(lanes['l1tick']['symbols']) not in (expected_l1, expected_l1 - {'301551.SZ'})
            or any(set(lanes[lane]['symbols']) != expected_l2 for lane in ('l2quote', 'l2order', 'l2transaction'))):
        raise ValueError('source scope drift requires review')
    lanes['l1tick']['symbols'] = list(profile['l1_symbols'])
    document.update(manifest_id='qmt-split-l1-21-l2-15-v1',
        approval_reference='conversation-L1-only-301551-and-split-runtime',
        approved_at_utc=datetime.now(timezone.utc).isoformat())
    document['source_config_export_sha256'] = sha256(encode(dict(l1=profile['l1_symbols'], l2=profile['l2_symbols']))).hexdigest()
    document['subscription_config_hash'] = subscription_config_hash(document)
    if validate_subscription_parity_manifest(document):
        raise ValueError('candidate source manifest invalid')
    return (json.dumps(document, sort_keys=True, indent=2) + '\n').encode()


def prepare_bundle(repo, candidate, output, source_identity, ingress_snapshot=None):
    repo, output = Path(repo).resolve(), Path(output).absolute()
    if not re.fullmatch(r'[0-9a-f]{40}', candidate):
        raise ValueError('fixed full candidate SHA required')
    resolved = subprocess.check_output(['git', 'rev-parse', candidate + '^{commit}'], cwd=repo, text=True).strip()
    if resolved != candidate:
        raise ValueError('candidate object mismatch')
    if subprocess.check_output(['git', 'status', '--porcelain'], cwd=repo):
        raise ValueError('commit reviewed source first; bundle requires clean checkout')
    if subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=repo, text=True).strip() != candidate:
        raise ValueError('prepare from the fixed candidate checkout')
    if output.exists():
        raise ValueError('bundle output must be new')
    output.mkdir(parents=True, mode=0o700)
    release = '/opt/data-platform/releases/' + candidate
    files = {}
    profile = json.loads((repo / 'deploy/realtime/split/split-runtime.example.json').read_text())
    source = make_source_plan(source_identity['manifest'], profile)
    subscriptions_hash = sha256(source).hexdigest()
    (output / 'split-subscriptions.json').write_bytes(source)
    files['split-subscriptions.json'] = subscriptions_hash
    activation = source_identity['activation']
    profile_id = activation['DATA_PLATFORM_QMT_PROFILE_ID']
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}', profile_id):
        raise ValueError('invalid source profile identity')
    source_marker = f'ENABLE_LINUX_L2_SOURCE_V1 {candidate} {profile_id} {subscriptions_hash}\n'
    approval_fields = ('DATA_PLATFORM_QMT_SDK_RELEASE', 'DATA_PLATFORM_QMT_PYTHON_ABI',
        'DATA_PLATFORM_QMT_VENDOR_RUNTIME_SHA256', 'DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT',
        'DATA_PLATFORM_QMT_PREVIOUS_SOURCE_PID', 'DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_UNIT',
        'DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_PID')
    values = [activation[key] for key in approval_fields]
    if any(not re.fullmatch(r'[A-Za-z0-9_.@:-]+', value) for value in values):
        raise ValueError('unsafe source activation identity')
    approval = ('APPROVE_LINUX_L2_SINGLE_SOURCE_DUAL_OUTPUT_V2 ' + profile_id + ' '
        + ' '.join(values[:3]) + ' ' + subscriptions_hash + ' ' + ' '.join(values[3:]) + '\n')
    for name, text in ((f'split-qmt-enabled-{candidate}', source_marker),
                       (f'split-source-approved-{candidate}', approval)):
        (output / name).write_text(text, encoding='utf8', newline='\n')
        files[name] = sha256(text.encode()).hexdigest()
    for source, target in (('data-platform-realtime-split@.service.in', 'data-platform-realtime-split@.service'),
                           ('source-control.conf.in', 'source-control.conf'),
                           ('source.env.in', f'split-source-{candidate}.env')):
        text = (repo / 'deploy/realtime/split' / source).read_text()
        text = text.replace('@SHA@', candidate).replace('@RELEASE@', release).replace('@SUBSCRIPTIONS_SHA@', subscriptions_hash)
        (output / target).write_text(text, encoding='utf8', newline='\n')
        files[target] = sha256(text.encode()).hexdigest()
    profile['source_manifest_sha256'] = subscriptions_hash
    profile_bytes = encode(profile)
    (output / 'split-runtime.json').write_bytes(profile_bytes)
    files['split-runtime.json'] = sha256(profile_bytes).hexdigest()
    ingress = None
    if ingress_snapshot is not None:
        original = ingress_snapshot['text']
        updated = adapt_stable_ingress(original, port=profile['gateway_port'],
                                       expected_sha256=ingress_snapshot['sha256'])
        for name, body in (('nginx-before.conf', original), ('nginx-candidate.conf', updated)):
            (output / name).write_text(body, encoding='utf8', newline='\n')
            files[name] = sha256(body.encode()).hexdigest()
        ingress = dict(path=ingress_snapshot['path'], original_sha256=ingress_snapshot['sha256'],
                       candidate_sha256=files['nginx-candidate.conf'], routes=list(ROUTES), recheck_required=True)
    manifest = dict(schema='split-release-bundle.v1', candidate=candidate, release=release,
        files=files, ingress=ingress, deployed=False, pushed=False,
        services=['data-platform-realtime-split@l1.service', 'data-platform-realtime-split@l2.service',
                  'data-platform-realtime-split@gateway.service'],
        source_unit='data-platform-realtime-qmt-source.service',
        required_before_activation=['origin_contains_fixed_candidate', 'dependency_and_full_diff_review',
            'server_subscription_and_identity_snapshot', 'source_candidate_activation_marker',
            'exact_old_configs_releases_pids_and_rollback_saved', 'dedicated_CH_schema_verified',
            'nginx_route_mapping_preserves_auth_and_nginx_test', 'formal_monitor_mapping_updated',
            'consumer_cutover_contract_acknowledged'],
        validation_order=['provision_dedicated_tables', 'install_candidate_units_disabled',
            'start_lanes_and_gateway', 'controlled_source_cutover', 'verify_candidates_and_six_WS',
            'switch_only_reviewed_ingress_routes', 'retire_reviewed_legacy_derived_workers',
            'verify_monitor_and_rollback_scope'])
    (output / 'manifest.json').write_bytes(encode(manifest))
    return manifest


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repo', required=True)
    parser.add_argument('--candidate', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--source-identity', required=True, help='read-only server source snapshot, no credentials')
    parser.add_argument('--ingress-snapshot', help='reviewed read-only stable ingress snapshot, no literal credentials')
    args = parser.parse_args(argv)
    print(json.dumps(prepare_bundle(args.repo, args.candidate, args.output,
                                   json.loads(Path(args.source_identity).read_text()),
                                   json.loads(Path(args.ingress_snapshot).read_text()) if args.ingress_snapshot else None)))


if __name__ == '__main__':
    main()
