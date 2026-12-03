"""Configuration gates and bounded compatibility checks for the existing cluster API."""
import json
from pathlib import Path
import subprocess
import sys

import pytest

from realtime.cluster.__main__ import read_config
from realtime.fit_archive.records import canonical
from realtime.standalone.config import load
from verification.native.p5.test_standalone import profile


def test_cluster_rejects_local_delivery_before_opening_infrastructure(tmp_path):
    config=tmp_path/"cluster.json"
    config.write_text(json.dumps(dict(local_delivery=dict(enabled=True))))
    with pytest.raises(ValueError,match="standalone only"):
        read_config(config)


@pytest.mark.parametrize("change",[
    {"archive_required":False}, {"capacity":0}, {"backend":"linux_shm"},
    {"channel":"../other"}, {"capacity":100000}, {"enabled":1}, {"extra":True},
    {"timing_profile":"realtime"}, {"archive_group_seconds":True}, {"archive_group_seconds":0},
])
def test_local_config_rejects_unsupported_profiles(tmp_path,change):
    cfg=profile(tmp_path,port=8123,input_frames=[])
    cfg["local_delivery"]=dict(enabled=True,backend="win_shm_spsc",channel="qmt.test",
                               capacity=1024,archive_required=True,**{})
    cfg["local_delivery"].update(change)
    path=tmp_path/"profile.json";path.write_bytes(canonical(cfg))
    with pytest.raises(ValueError):
        load(path)


@pytest.mark.parametrize('timing',['normal','unbound_above_normal','pinned_above_normal'])
def test_explicit_scheduling_profiles(tmp_path,timing):
    cfg=profile(tmp_path,port=8123,input_frames=[])
    cfg['local_delivery']=dict(enabled=True,backend='inproc_spsc',channel='qmt.schedule',capacity=1024,
        archive_required=True,timing_profile=timing)
    path=tmp_path/'profile.json';path.write_bytes(canonical(cfg))
    assert load(path)['local_delivery']['timing_profile']==timing


def test_default_off_and_explicit_rollback_configuration(tmp_path):
    cfg=profile(tmp_path,port=8123,input_frames=[])
    path=tmp_path/"profile.json";path.write_bytes(canonical(cfg))
    assert load(path)["local_delivery"]=={"enabled":False}
    cfg["local_delivery"]={"enabled":False}
    path.write_bytes(canonical(cfg))
    assert load(path)["local_delivery"]=={"enabled":False}
