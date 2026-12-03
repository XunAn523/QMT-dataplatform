import csv
import pytest
from verification.native.local_delivery.trace_check import analyze


def fixture(tmp_path,mode):
    prefix=tmp_path/'trace';old=tmp_path/'old.csv'
    def write(path,rows):
        with path.open('w',newline='') as f:
            writer=csv.DictWriter(f,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
    producers=[];receivers=[]
    for n in range(1,5):
        producers.append(dict(sequence=n,ready_ticks=10,encoded_ticks=11,attempt_ticks=12,copied_ticks=13,
            commit_begin_ticks=14,commit_end_ticks=15,completed_ticks=18))
        receivers.append(dict(sequence=n,observed_ticks=15,view_ticks=16,usable_ticks=17))
    if mode=='overlap':producers[2].update(commit_end_ticks=18,completed_ticks=19)
    if mode=='reorder':receivers[2]['sequence']=2
    if mode=='clock':receivers[2]['usable_ticks']=15
    if mode=='mismatch':receivers[2]['view_ticks']=17
    write(tmp_path/'trace.producer.csv',producers);write(tmp_path/'trace.receiver.csv',receivers)
    write(old,[dict(sequence=3,ready_ticks=10,received_ticks=16)])
    return analyze(prefix,old,1,0,1_000_000)


@pytest.mark.parametrize('mode',['normal','overlap'])
def test_commit_interval_can_overlap_receive(tmp_path,mode):
    result=fixture(tmp_path,mode)
    assert result['measured']==1 and result['stages_us']['ready_to_usable']['p50']==7


@pytest.mark.parametrize('mode',['reorder','clock','mismatch'])
def test_trace_rejects_changed_evidence(tmp_path,mode):
    with pytest.raises(ValueError):fixture(tmp_path,mode)
