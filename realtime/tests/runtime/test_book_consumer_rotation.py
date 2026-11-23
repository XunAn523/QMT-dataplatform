import asyncio
from realtime.split_runtime.gateway import GatewayPool


def test_dirty_symbol_rotation_is_bounded_and_isolated_for_twenty_consumers():
    async def scenario():
        pool=GatewayPool();symbols=tuple(f'{600900+i}.SH' for i in range(15))
        pool.status('l2',True)
        tokens=[pool.watch_book(symbols) for _ in range(20)]
        def publish(sequence):
            for symbol in symbols:pool.publish('l2_book',dict(symbol=symbol,book_sequence=sequence,
                quality='COMPLETE',bids=[],asks=[]))
        try:
            publish(1)
            first={t:pool.book_updates(t)[0][0][0][1] for t in tokens[:-1]}
            publish(2)
            for t in tokens[:-1]:
                values,_=pool.book_updates(t)
                assert values[0][0][1]!=first[t]
                assert len(values)==15 and all(row[1][1]['book_sequence']==2 for row in values)
            # A consumer that has not resumed owns only one latest dirty set,
            # not 30 event records and not another consumer's progress.
            slow=pool._book_waiters[tokens[-1]]
            assert len(slow['dirty'])==15
            assert all(len(row['dirty'])<=15 for row in pool._book_waiters.values())
        finally:
            for token in tokens:pool.unwatch_book(token)
        assert pool.book_wakeup_metrics()==dict(waiters=0,pending=0)
    asyncio.run(scenario())
