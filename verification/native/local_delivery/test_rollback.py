"""Explicitly disabled local delivery uses only the original publishing path."""
import json
import os
from pathlib import Path
from time import monotonic

import httpx
from websockets.sync.client import connect

from realtime.fit_archive.local import LocalArchive
from realtime.standalone.runtime import Standalone
from verification.native.p5.test_standalone import AUTH, SYMBOL, available, launch, profile, response


def test_disabled_local_delivery_rolls_back_to_original_service(launch,tmp_path,monkeypatch):
    # Observe the real barrier without changing its configured deadline or result.
    barriers=[]
    original=Standalone._day_barrier
    def observed(self,*args,**kwargs):
        started=monotonic();error=None
        try:
            return original(self,*args,**kwargs)
        except Exception as exc:
            error=type(exc).__name__+": "+str(exc)
            raise
        finally:
            barriers.append(dict(seconds=monotonic()-started,error=error,
                l1=self.l1.view(),l2_queue=self.l2_queue.metrics()))
    monkeypatch.setattr(Standalone,"_day_barrier",observed)
    config=profile(tmp_path,port=os.environ["QMT_FIT_CH_PORT"])
    config["local_delivery"]={"enabled":False}
    cfg,base,ws=launch(config)
    with httpx.Client(base_url=base,headers=AUTH,timeout=10) as client:
        state=available(lambda:client.get("/api/v1/realtime/status").json(),
            check=lambda x:x.get("replay_complete") or x.get("failure"),seconds=30)
        evidence=Path(os.getenv("QMT_LOCAL_REPORT",str(tmp_path)))/"rollback-state.json"
        evidence.write_text(json.dumps(dict(state=state,barriers=barriers),ensure_ascii=False,indent=2),encoding="utf-8")
        assert state["failure"] is None,state
        assert state["local_delivery"]==dict(enabled=False,sequence=0,gate_state=None)
        assert state["counters"]["l2_processed"]==5
        assert state["counters"].get("local_book_publications",0)==0
        assert state["archive"]["dropped"]==0
        with connect(ws+"/ws/l2/book?symbol="+SYMBOL,additional_headers=AUTH) as socket:
            assert response(socket,lambda row:row.get("event_type")=="l2.book")["payload"]["symbol"]==SYMBOL
        archive=LocalArchive(cfg["root"]/"l2-archive")
        rows=[row for batch in archive.batches() for row in archive.read_local(batch)]
        assert len(rows)==6
        assert all("delivery" not in row["body"] for row in rows)
        assert rows[0]["body"]["request"]["op"]=="configure"

