"""Child-only abrupt exits at the original durable publication boundaries."""
import asyncio
import os
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT))
from verification.native.async_storage.test_l1_storage import opened,SessionState,Owner,keys


async def main():
    root,dep,point=Path(sys.argv[1]),sys.argv[2],sys.argv[3]
    async def fault(phase,db,op):
        if op.startswith('reserve:') and phase==point:os._exit(73)
    async with opened(root,dep,fault=fault) as (store,c):
        def domain():
            state=SessionState(store,c,Owner(root),'2026-12-03')
            state.put('source_cut',{'sequence':123,'decimal':'0.100000000000000000001'})
            won=state.reserve_many(keys())
            assert won==(True,)*5
            if point=='before_send':os._exit(73)
            # This is the one attempt boundary, including a failed send.
            print('SEND_ATTEMPT',flush=True)
            os._exit(73)
        await c.run(domain)


if __name__=='__main__':asyncio.run(main())
