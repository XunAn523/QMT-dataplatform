from realtime.tests.runtime.l1_source_fixtures import source_tick
import base64
from hashlib import sha256

import pytest

from realtime.split_runtime.protocol import NS
from realtime.tests.runtime.test_l1_no_update_recovery import idle_lane, receive, following_event


@pytest.mark.parametrize('change,reason', [
    ({'seq':562}, 'FEED_SEQUENCE_NOT_ADJACENT'),
    ({'price':64.16}, 'PRICE_CHANGED'),
    ({'volume':1306}, 'CUMULATIVE_VOLUME_CHANGED'),
    ({'amount':8433501}, 'CUMULATIVE_AMOUNT_CHANGED'),
])
def test_missing_minute_retains_exact_failed_proof_and_following_original(idle_lane, change, reason):
    lane, previous, end, sent, incidents = idle_lane
    source_tick(lane,end + 3 * NS)
    receive(lane, following_event(previous, end, **change), end + 12 * NS)
    detail = [details for code, _, details in incidents if code == 'NO_VERIFIED_MINUTE'][-1]
    evidence = detail['no_update_evidence']
    assert reason in evidence['failed_checks']
    assert evidence['baseline']['sequence'] == previous.feed_sequence
    assert evidence['following']['sequence'] == change.get('seq',561)
    original = evidence['following_wal_record']
    body = base64.b64decode(original['payload_b64'])
    assert len(body) == original['bytes']
    assert sha256(body).hexdigest() == original['sha256']
    assert not any(value['bar']['label_ns'] == end for _,value,_ in lane.state.pending())
    assert not any(row['label_ns'] == end for row in sent)


def test_no_following_fact_does_not_claim_zero_volume(idle_lane):
    lane, previous, end, sent, incidents = idle_lane
    source_tick(lane,end + 3 * NS)
    detail = [details for code, _, details in incidents if code == 'NO_VERIFIED_MINUTE'][-1]
    assert 'NO_FOLLOWING_FACT' in detail['no_update_evidence']['failed_checks']
    assert detail['no_update_evidence']['following'] is None
    assert not sent


def test_valid_idle_proof_keeps_original_and_no_ws_correction(idle_lane):
    lane, previous, end, sent, incidents = idle_lane
    source_tick(lane,end + 3 * NS)
    receive(lane, following_event(previous, end), end + 12 * NS)
    detail = [details for code, _, details in incidents if code == 'NO_UPDATE_MINUTE_RECOVERED'][-1]
    assert detail['no_update_evidence']['failed_checks'] == ()
    assert detail['no_update_evidence']['following_wal_record']['payload_b64']
    assert not any(row['label_ns'] == end for row in sent)


def test_real_gap_is_named_even_when_counters_match(idle_lane):
    lane, previous, end, sent, incidents = idle_lane
    source_tick(lane,end + 3 * NS)
    lane.gap(previous.symbol,'SOURCE_TRANSPORT_GAP',end+4*NS)
    receive(lane,following_event(previous,end),end+12*NS)
    detail=[details for code,_,details in incidents if code=='NO_VERIFIED_MINUTE'][-1]
    assert 'RECOVERY_NOT_AUTHORIZED' in detail['no_update_evidence']['failed_checks']
    assert detail['last_source_gap']['reason']=='SOURCE_TRANSPORT_GAP'
    assert not any(value['bar']['label_ns']==end for _,value,_ in lane.state.pending())
