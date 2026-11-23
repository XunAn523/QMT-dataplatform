from realtime.tests.runtime.test_l1_write_batching import state_at,keys

def test_idle_ticks_and_barriers_do_not_open_write_transactions(tmp_path):
    with state_at(tmp_path) as state:
        sql=[];state.db.set_trace_callback(sql.append)
        for _ in range(100):
            with state.batch_updates():
                assert state.pending()==[]
                state.flush_updates()
        assert not any(v.startswith(('BEGIN','COMMIT')) for v in sql)
        assert state.transaction_metrics()['commits']==0

def test_identical_metadata_is_not_rewritten_and_real_barrier_is_durable(tmp_path):
    with state_at(tmp_path) as state:
        state.put('stable',{'generation':190})
        sql=[];state.db.set_trace_callback(sql.append)
        with state.batch_updates():state.put('stable',{'generation':190})
        assert not any(v.startswith(('INSERT','BEGIN','COMMIT')) for v in sql)
        with state.batch_updates():
            state.put('before',1);state.reserve_many(keys())
            state.put('after',2);state.flush_updates()
        assert state.get('before')==1 and state.get('after')==2
        assert not state.db.in_transaction
