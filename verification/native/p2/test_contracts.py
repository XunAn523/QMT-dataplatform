"""Adapter failure behavior and acceptance harness negative controls."""
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import pytest
sys.path.insert(0,str(Path(__file__).resolve().parent))
from reference import ROOT, Oracle
from fixtures import Scene, quote, order
sys.path.insert(0,str(ROOT/'verification/native/tools'))
from verify import first_difference

EXE=os.environ.get('QMT_L2_EXE',str(ROOT/'build/native-windows-release/Release/qmt-l2-replay.exe'))
def invoke(commands):
    return subprocess.run([EXE],input=''.join(json.dumps(c)+'\n' for c in commands).encode(),capture_output=True,timeout=15)

@pytest.mark.parametrize('value',[True,0,1,'false',None])
def test_offline_configuration_fails_closed(value):
    s=Scene('offline',[]);s.config['allow_live']=value
    r=invoke([s.config]);assert r.returncode==2 and not r.stdout

def test_invalid_reconfiguration_cannot_continue_previous_state():
    s=Scene('reconfigure',[]).take(quote(100));bad=dict(s.config,mode='invalid')
    r=invoke(s.steps+[bad]+s.steps[1:]);assert r.returncode==2
    assert len(r.stdout.splitlines())==len(s.steps)

def test_bounded_frame_without_newline():
    r=subprocess.run([EXE],input=b' '*(16*1024*1024+1),capture_output=True,timeout=15)
    assert r.returncode==2 and b'frame limit' in r.stderr and not r.stdout

def test_json_depth_is_bounded():
    r=subprocess.run([EXE],input=b'['*1000+b'0'+b']'*1000,capture_output=True,timeout=15)
    assert r.returncode==2 and b'depth exceeded' in r.stderr and not r.stdout

@pytest.mark.parametrize('field,value',[('received_at_utc_ns',2**63),('source_sequence',2**64),('source_generation',0),('feed_sequence',True)])
def test_out_of_envelope_identity_is_rejected_without_state(field,value):
    s=Scene('bounds',[]).take(quote(100));s.steps[-1]['input'][field]=value
    r=invoke(s.steps);rows=[json.loads(x) for x in r.stdout.splitlines()]
    assert r.returncode==0 and rows[-1]['error'] and rows[-1]['state']['states']==[]

@pytest.mark.parametrize('mutation',['quantity','before_image','reason','no_output','identity'])
def test_differential_detects_injected_corruption(mutation):
    s=Scene('negative',[]).take(quote(100)).take(order(200));oracle=Oracle()
    expected=[oracle.step(c) for c in s.steps];actual=copy.deepcopy(expected)
    row=actual[-1]
    if mutation=='quantity':row['state']['states'][0]['bids'][0][1]+=1
    elif mutation=='before_image':row['state']['states'][0]['recent'][0]['before'].clear()
    elif mutation=='reason':row['result']['quality_reasons'].append('INJECTED_SAME_SEQUENCE_DIAGNOSTIC')
    elif mutation=='no_output':row['result']=None
    elif mutation=='identity':row['result']['input_sequence']+=1
    assert first_difference(expected,actual) is not None
