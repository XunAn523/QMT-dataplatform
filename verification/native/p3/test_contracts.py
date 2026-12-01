import json,os,subprocess,sys
from pathlib import Path
import pytest
ROOT=Path(__file__).resolve().parents[3]
EXE=Path(os.environ.get('QMT_L1_EXE',ROOT/'build/native-windows-release/Release/qmt-l1-replay.exe'))
def invoke(body,args=()):return subprocess.run([str(EXE),*args],input=body,capture_output=True,timeout=30)
def test_offline_only():
    r=invoke(b'',('--version',));v=json.loads(r.stdout);assert v['mode']=='offline_only' and len(v['source_hash'])==64
    assert invoke(b'',('--live',)).returncode==2
@pytest.mark.parametrize('body',[b'{',b'[]',b'{}',b'null',b'{"op":true}',b'['*66+b']'*66,b'x'*(16*1024*1024+1)],ids=['incomplete','array_root','missing_op','null_root','bad_op_type','depth_limit','byte_limit'])
def test_malformed_or_unbounded_frame(body):assert invoke(body).returncode==2
@pytest.mark.parametrize('value',[True,False,None,12,12.3,[],{}, {'$decimal':123}])
def test_decimal_type_does_not_silently_coerce(value):
    r=invoke((json.dumps(dict(op='decimal',a=value,operation='str'))+'\n').encode());assert r.returncode==0;assert json.loads(r.stdout)['error']
@pytest.mark.parametrize('precision',[0,-1,1001,2**31-1])
def test_numeric_precision_bound(precision):
    r=invoke((json.dumps(dict(op='decimal',a='1',b='2',operation='div',precision=precision))+'\n').encode());assert json.loads(r.stdout)['error']
def test_unknown_operation_is_not_success():
    r=invoke(b'{"op":"enable_live"}\n');assert json.loads(r.stdout)['error']=='unknown L1 operation'
def test_oracle_preserves_native_empty_environment_values():
    code="""import os,subprocess,sys
from fixtures import scenarios
from reference import Oracle
commands=next(c for n,r,c in scenarios() if n=='lunch_restart_proof')
assert Oracle().step(commands[0])['error'] is None
actual=subprocess.check_output([sys.executable,'-c',"import os;print(repr(os.getenv('QMT_EMPTY_TEST')))"])
assert actual.decode().strip()=="''",actual
"""
    result=subprocess.run([sys.executable,'-c',code],cwd=ROOT/'verification/native/p3',env=dict(os.environ,QMT_EMPTY_TEST=''),capture_output=True,timeout=30)
    assert result.returncode==0,result.stderr.decode('utf-8','replace')
