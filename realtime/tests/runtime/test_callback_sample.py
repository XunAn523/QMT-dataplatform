from copy import deepcopy
import pytest
from realtime.benchmarks.callback_sample import audit_callback_sample


def sample():
    return [{'source_session_id': 'test', 'source_generation': 1,
             'symbol': symbol, 'feed_kind': 'l1_tick',
             'metadata': {'native_callback_seq': 10, 'native_batch_record_index': i,
                          'native_batch_record_count': 2,
                          'native_callback_symbol_index': si, 'native_callback_symbol_count': 2}}
            for si, symbol in enumerate(('000001.SZ', '600000.SH')) for i in range(2)]


def test_complete_multi_symbol_callback():
    result=audit_callback_sample(sample())
    assert result['passed'] and result['records']==4
    assert result['callbacks']==1 and result['symbol_batches']==2


@pytest.mark.parametrize('mode', ['empty', 'missing_ids', 'missing_symbol', 'missing_fragment',
                                 'duplicate', 'reordered', 'inconsistent_count', 'boolean', 'oversized', 'duplicate_symbol_index'])
def test_incomplete_or_corrupt_capture_never_passes(mode):
    rows=deepcopy(sample())
    if mode=='empty': rows=[]
    elif mode=='missing_ids': rows[0]['metadata']={}
    elif mode=='missing_symbol': rows=rows[:2]
    elif mode=='missing_fragment': rows.pop()
    elif mode=='duplicate': rows.append(deepcopy(rows[0]))
    elif mode=='reordered': rows[0],rows[1]=rows[1],rows[0]
    elif mode=='inconsistent_count': rows[0]['metadata']['native_batch_record_count']=3
    elif mode=='boolean': rows[0]['metadata']['native_batch_record_index']=False
    elif mode=='oversized': rows[0]['metadata']['native_callback_symbol_count']=10001
    elif mode=='duplicate_symbol_index': rows[2]['metadata']['native_callback_symbol_index']=0
    assert not audit_callback_sample(rows)['passed']


def test_sessions_and_generations_do_not_complete_each_others_partial_batches():
    rows=sample();rows[2]['source_generation']=2;rows[3]['source_generation']=2
    assert not audit_callback_sample(rows)['passed']
