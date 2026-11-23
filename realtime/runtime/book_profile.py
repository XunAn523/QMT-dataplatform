"""Default-off derived profile and cold release planning, not an activation API.

Only explicit local shadow assembly is supported before C03/C10 qualification.
No import or call modifies the existing role service, SDK, subscription or unit.
"""
import re
from realtime.runtime.book_capacity import assess_capacity,integer,METRICS
from realtime.runtime.book_bounded_queue import BoundedBookQueue
from realtime.runtime.book_partition import RouteTable
from realtime.runtime.book_dispatcher import BookDispatcher
from realtime.runtime.book_partition_worker import PartitionWorker
from realtime.runtime.book_gateway import BookGateway
from realtime.runtime.book_resources import validate as validate_resources,render_limits


def validate_profile(value,*,now_utc_ns):
    required={'schema','enabled','candidate_commit','routes','capacity','identity','resources','queues',
              'max_connections','mode','state_namespace','host_scope'}
    if not isinstance(value,dict) or set(value)!=required or value['schema']!='book-private-profile.v1':
        raise ValueError('private_book_profile_fields')
    if type(value['enabled']) is not bool: raise ValueError('explicit_enabled_boolean_required')
    if not isinstance(value['candidate_commit'],str) or re.fullmatch('[a-f0-9]{40}',value['candidate_commit']) is None:
        raise ValueError('private_book_full_candidate_required')
    if value['host_scope']!='single_host_local_filesystem' or value['mode'] not in ('off','counter','trace'):
        raise ValueError('private_book_host_or_mode')
    if not isinstance(value['state_namespace'],str) or re.fullmatch('[a-z0-9][a-z0-9-]{0,63}',value['state_namespace']) is None:
        raise ValueError('private_state_namespace')
    routes=RouteTable(**value['routes'])
    if set(routes.assignment.values())!=set(range(routes.partitions)):
        raise ValueError('empty_partitions_not_approved')
    validate_resources(value['resources'])
    if (value['resources']['partitions']!=routes.partitions or
        value['resources']['max_connections']!=value['max_connections']):
        raise ValueError('private_book_resource_topology_mismatch')
    integer(value['max_connections'],'connections',minimum=1)
    queue=value['queues']
    if not isinstance(queue,dict) or set(queue)!={'max_items','max_bytes','max_age_ns'}:
        raise ValueError('private_queue_fields')
    BoundedBookQueue(**queue)
    if queue['max_bytes']!=value['resources']['connection_queue_bytes']:
        raise ValueError('queue_resource_budget_mismatch')
    identity=value['identity']
    if (identity.get('candidate_commit'),identity.get('route_sha256'))!=(value['candidate_commit'],routes.sha256):
        raise ValueError('private_book_identity_mismatch')
    # Validate a declared envelope against itself. This is schema/time/identity
    # checking only; it does NOT manufacture measured capacity qualification.
    assessment=assess_capacity(value['capacity'],dict(symbols=list(routes.assignment),
        metrics=value['capacity'].get('limits'),input_complete=True,evidence_kind='synthetic'),
        identity,now_utc_ns=now_utc_ns)
    if not assessment['within_profile'] or set(value['capacity']['symbols'])!=set(routes.assignment):
        raise ValueError('private_book_capacity_identity_or_expiry')
    if value['max_connections']>value['capacity']['limits']['connections']:
        raise ValueError('private_book_connection_admission')
    return routes


def assemble_shadow(value,*,now_utc_ns,allow_local_shadow=False):
    routes=validate_profile(value,now_utc_ns=now_utc_ns)
    if not value['enabled']: return None
    if allow_local_shadow is not True: raise ValueError('local_shadow_only_no_production_activation')
    dispatcher=BookDispatcher(routes,**value['queues'])
    workers=tuple(PartitionWorker(routes,partition=p,replica=r,mode=value['mode'])
                  for p in range(routes.partitions) for r in ('r0','r1'))
    gateway=BookGateway(routes,max_connections=value['max_connections'],**value['queues'])
    return dict(dispatcher=dispatcher,workers=workers,gateway=gateway,
                runtime_activation_allowed=False,scope='local_shadow_only')


def release_plan(value,*,now_utc_ns):
    routes=validate_profile(value,now_utc_ns=now_utc_ns)
    components=[];release='/opt/data-platform/releases/'+value['candidate_commit']
    namespace=value['state_namespace']
    for role in ('router','gateway',*(f'p{p}-{r}' for p in range(routes.partitions) for r in ('r0','r1'))):
        budget=dict(value['resources'])
        if role in ('router','gateway'):
            budget['worker_memory_bytes']=budget[role+'_memory_bytes']
            budget['worker_cpu_millicores']=budget[role+'_cpu_millicores']
        components.append(dict(unit=f'data-platform-book-private-{namespace}-{role}.service',
            role=role,release=release,route_sha256=routes.sha256,
            state_directory=f'/var/lib/data-platform/book-private/{namespace}/{role}',
            resource_limits=render_limits(budget),enabled=False,
            activation='BLOCKED_PENDING_PERFORMANCE_CAPACITY_AND_SITE_REVIEW',
            rollback='fence_new_owner_then_verify_old_cursor_and_payload_before_selecting'))
    return dict(schema='book-private-release-plan.v1',candidate_commit=value['candidate_commit'],
        components=components,deployment_allowed=False,shared_role_service_modified=False,
        missing_site_fields=['existing_component_mapping','exact_old_config','input_endpoint_ownership',
            'checkpoint_and_owner_manifest','C03_C10_C11_receipts','explicit_window_and_lock'],
        prohibited_actions=['source_restart','datacenter_restart','raw_writer_restart','original_gateway_change',
            'subscription_change','nginx_change','global_release_switch','dependency_upgrade'])
