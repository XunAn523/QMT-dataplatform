import json,time
from fastapi.testclient import TestClient
from realtime.function_public_gateway import FunctionPool,make_app


def test_health_serves_preencoded_snapshot_without_rebuilding_diagnostics():
    from realtime.split_runtime.gateway_health import GatewayHealthCache
    core=FunctionPool('l2_features');body=b'{"pid":42,"ready":false,"observed_mono_ns":100}'
    cache=object.__new__(GatewayHealthCache);cache.cached=(body,100)
    assert cache.response(now_ns=101)==(body,1)
    assert cache.response(now_ns=5_000_000_101) is None
    core.health_cache=type('Cache',(),{'response':lambda _: (body,1)})()
    core.pool.precise_metrics=lambda:(_ for _ in ()).throw(AssertionError('HTTP rebuilt diagnostics'))
    with TestClient(make_app(core,l1_symbols=('600900.SH',),l2_symbols=('600900.SH',),max_connections=20)) as client:
        response=client.get('/health');assert response.status_code==200 and response.content==body
        core.health_cache=type('Cache',(),{'response':lambda _:None})()
        assert client.get('/health').status_code==503


def test_health_json_is_formatted_by_separate_process_and_keeps_actual_snapshot_time(tmp_path):
    from realtime.split_runtime.gateway_health import GatewayHealthCache
    from realtime.function_public_gateway import health_snapshot
    import os
    root=tmp_path/'function-public-gateway-l2_features';root.mkdir()
    cache=GatewayHealthCache(root)
    try:
        core=FunctionPool('l2_features');value=health_snapshot(core,20,compact=True)
        assert cache.offer(value)
        limit=time.monotonic()+3
        while cache.response() is None and time.monotonic()<limit:time.sleep(.005)
        body,age=cache.response();row=json.loads(body)
        assert row['observed_mono_ns']==value['observed_mono_ns'] and age>=0
        assert row['pid']==os.getpid()!=cache.operation.process.pid
        assert row['book_send_attribution_maxima']['schema']=='book-maxima.zlib-json.v1'
        assert '_compressed_book_maxima' not in row
    finally:cache.close()
