from dataclasses import replace
import pytest

from realtime.runtime.book_gateway import BookGateway
from realtime.runtime.book_partition import RouteTable, Packet
from realtime.runtime.book_partition_worker import PartitionWorker
from realtime.streaming import StreamKind, SubscriptionRequest
from realtime.tests.runtime.test_live_stages import fact


def setup():
    routes=RouteTable(1,{fact().symbol:0,"000333.SZ":1},partitions=2)
    gateway=BookGateway(routes,max_connections=4,max_items=1,max_bytes=100000,max_age_ns=100,
                        clock=lambda:1)
    gateway.activate(0,"r0",1)
    gateway.activate(1,"r0",1)
    worker=PartitionWorker(routes,partition=0,replica="r0")
    output=worker.process(Packet.from_fact(fact(),route=routes.sha256,partition=0,dispatch_sequence=1,e0=1))[0]
    return gateway,replace(output,authoritative=True)


def subscribe(gateway,symbol=None):
    return gateway.subscribe(SubscriptionRequest(source_id="qmt",stream=StreamKind.L2_BOOK,
                             symbols=(symbol or fact().symbol,),depth=10))


def test_slow_client_does_not_stall_other_clients_and_filters_symbols():
    gateway,output=setup()
    slow=subscribe(gateway); fast=subscribe(gateway); other=subscribe(gateway,"000333.SZ")
    gateway.accept(output)
    assert fast.try_next_message()["payload"]["symbol"] == fact().symbol
    from realtime.runtime.public_live_codec import encode_public_live_envelope
    body=output.envelope()["payload"]
    body["book_sequence"]+=1
    header,payload=encode_public_live_envelope(source_id="qmt",stream="l2-book",event_type="l2.book",payload=body,published_at_utc_ns=1)
    gateway.accept(replace(output,key=output.key+"next",header=header,payload=payload))
    assert slow.needs_resync
    assert slow.try_next_message()["event_type"] == "control.resync_required"
    assert fast.try_next_message()["event_type"] == "l2.book"
    assert other.try_next_message() is None


def test_shadow_conflict_and_stale_epoch_are_not_silently_selected():
    gateway,output=setup(); subscription=subscribe(gateway)
    assert not gateway.accept(replace(output,replica="r1",authoritative=False))
    assert gateway.accept(output)
    assert not gateway.accept(output)
    assert not gateway.accept(replace(output,epoch=2))
    assert gateway.snapshot()["stale_epoch"] == 1


def test_owner_epoch_requires_forward_progress_and_resume_is_explicit():
    gateway,output=setup()
    with pytest.raises(ValueError): gateway.activate(0,"r1",1)
    gateway.activate(0,"r1",2)
    assert not gateway.accept(output)
    with pytest.raises(ValueError,match="does not support resume_from"):
        SubscriptionRequest(source_id="qmt",stream=StreamKind.L2_BOOK,
            symbols=(fact().symbol,),depth=10,resume_from="old-cursor")


def test_actual_public_app_adapter_keeps_wire_contract():
    from fastapi.testclient import TestClient
    from realtime.ws_gateway import create_app
    from realtime.poller_owner.runtime_mode import RuntimeMode
    gateway,output=setup()
    observed=[]
    app=create_app(gateway,runtime_mode=RuntimeMode.REPLAY,stream_route="/ws/l2-book",
                   book_send_observer=lambda event,stamp:observed.append((event,stamp)))
    with TestClient(app) as client:
        with client.websocket_connect("/ws/l2-book") as socket:
            socket.send_json(dict(op="subscribe",source_id="qmt",stream="l2-book",symbols=[fact().symbol],depth=10))
            assert socket.receive_json()["event_type"] == "control.subscribed"
            assert client.portal.call(gateway.accept,output)
            body=socket.receive_json()
            assert body["payload"] == output.envelope()["payload"]
            assert not any(key.startswith("_") for key in body)
    assert len(observed)==1
    assert "_book_context" in observed[0][0]


def test_gateway_queue_does_not_decode_the_same_event_before_public_send(monkeypatch):
    """The bounded byte copy may carry its already projected private event."""
    import realtime.runtime.book_gateway as module

    gateway,output=setup(); subscription=subscribe(gateway)
    expected_payload=output.envelope()["payload"]
    assert gateway.accept(output)

    def unexpected_decode(*_args,**_kwargs):
        raise AssertionError("gateway queue performed a redundant JSON decode")

    monkeypatch.setattr(module.json,"loads",unexpected_decode)
    event=subscription.try_next_message()
    assert event["payload"] == expected_payload
    assert event["subscription_id"] == subscription.subscription_id


def test_gateway_replica_hash_binds_exact_canonical_payload_bytes():
    import realtime.runtime.book_gateway as module
    from realtime.runtime.book_ledger import payload_hash

    _,output=setup()
    assert module._payload_wire_hash(output) == payload_hash(output.envelope()["payload"])


def test_consumer_queue_bytes_exclude_private_observation_context(monkeypatch):
    import realtime.runtime.book_gateway as module

    encoded=[]
    original=module.json.dumps

    def observe(value,*args,**kwargs):
        encoded.append(value)
        return original(value,*args,**kwargs)

    monkeypatch.setattr(module.json,"dumps",observe)
    gateway,output=setup(); subscription=subscribe(gateway)
    assert gateway.accept(output)
    assert encoded and "_book_context" not in encoded[-1]
    assert "_book_context" in subscription.try_next_message()


def test_replica_conflict_is_explicit_and_terminal():
    from realtime.runtime.public_live_codec import encode_public_live_envelope
    gateway,output=setup(); sub=subscribe(gateway)
    gateway.accept(output)
    body=output.envelope()["payload"]
    body["quality_reasons"]=["conflicting_replica"]
    header,payload=encode_public_live_envelope(source_id="qmt",stream="l2-book",event_type="l2.book",payload=body,published_at_utc_ns=1)
    assert not gateway.accept(replace(output,header=header,payload=payload,replica="r1",authoritative=False))
    assert sub.needs_resync
    assert gateway.snapshot()["conflicts"]==1


def test_duplicate_cannot_reappear_after_bounded_identity_cache_eviction():
    gateway,output=setup(); sub=subscribe(gateway)
    assert gateway.accept(output)
    sub.try_next_message()
    gateway._seen.clear()  # Simulate bounded dedup eviction without 65k allocations.
    assert not gateway.accept(output)
    assert sub.try_next_message() is None


def test_cold_owner_change_cannot_erase_public_sequence_floor():
    gateway,output=setup(); sub=subscribe(gateway)
    assert gateway.accept(output)
    sub.try_next_message()
    gateway.activate(0,"r1",2)
    assert not gateway.accept(replace(output,replica="r1",epoch=2,key=output.key+"recovered"))
    assert sub.needs_resync
