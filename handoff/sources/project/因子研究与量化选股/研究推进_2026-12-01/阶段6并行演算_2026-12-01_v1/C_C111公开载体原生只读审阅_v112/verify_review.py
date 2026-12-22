"""Verify native Read scope and reproduce budget-failure receipt accounting on artificial inputs."""
import importlib.util
import json
import os
import sqlite3
from pathlib import Path

H=Path(__file__).resolve().parent
N=H.parent
review=json.loads((H/'router_result.json').read_bytes())
scope=json.loads((H/'review_scope.json').read_bytes())
assert review['status']=='completed' and review['exit_code']==0 and review['read_dirs']==[]
assert review['cwd']==scope['bundle']
r=review['result']
assert r['observed_models']==['claude-sonnet-5-5'] and r['native_session_id']
paths={e['copy']['path'] for e in scope['files']}
trace=r['tool_trace']
assert len(trace)==4 and {x['input']['file_path'] for x in trace}==paths
assert all(x['tool']=='Read' and x['completed'] and x['is_error'] is False for x in trace)

source=N/'C_财报162历史样本共享载体入口_v111/carrier.py'
spec=importlib.util.spec_from_file_location('_c112_original_c111',source)
old=importlib.util.module_from_spec(spec);spec.loader.exec_module(old)
assert all(old.manifest_pin(Path(f['source']['path']))==f['source'] and
           old.manifest_pin(Path(f['copy']['path']))==f['copy'] for f in scope['files'])
p=old.frozen_prepare(old.P_PATH.read_bytes())
fixture=N/'C_财报共享载体行序与通知保留修复_v113/artificial_v1'
receiptdir=fixture/'carrier'
a=json.loads((receiptdir/'STARTED.json').read_bytes())
assert a['origin']=='ARTIFICIAL' and all(Path(x['path']).is_relative_to(fixture/'inputs') for x in a['prepared_pins'])
pins=a['prepared_pins']
parts=[]
for part,bnds,count in [('part-a',[10,13],4),('part-b',[20,21],2)]:
    selected={}
    for role in old.ROLES:
        label='context.ndjson.gz' if role=='report_context' else role+'.parquet'
        v,=[x for x in pins if Path(x['path']).parent.name==part and Path(x['path']).name==label]
        selected[role]=v
    parts.append(dict(part_id=part,physical_ordinal_range=bnds,rows=count,files=selected))
start=H/'artificial_failure_after_chunk'
original=old.insert_chunk

def fail_after_commit(*args):
    original(*args)
    raise ValueError('TEST_INJECT_AFTER_ONE_DURABLE_CHUNK')

old.insert_chunk=fail_after_commit
try:
    old.build(start,'ARTIFICIAL',set(a['targets']),parts,pins[0],pins,
              old.LIMITS|{'reserve_bytes':0,'output_bytes':8<<20},p,sum(x['bytes'] for x in pins),
              {'artificial_fault_injection':True})
except ValueError as error:
    assert str(error)=='TEST_INJECT_AFTER_ONE_DURABLE_CHUNK'
else:
    raise AssertionError('expected injected failure')
failure=json.loads((start/'FAILURE.json').read_bytes())
assert not (start/'CARRIER_READY.json').exists()
with sqlite3.connect((start/'carrier.sqlite').as_uri()+'?mode=ro',uri=True) as db:
    count=db.execute('SELECT count(*) FROM physical').fetchone()[0]
assert failure['any_committed_rows']==0 and count>0
evidence=dict(status='NATIVE_REVIEW_SCOPE_VERIFIED_ARTIFICIAL_FAILURE_COUNTER_REPRODUCED',pid=os.getpid(),
 job=review['job'],native_session_id=r['native_session_id'],native_pid=review['child_pid'],
 model=r['observed_models'][0],read_files=trace,native_exit=review['exit_code'],
 injected_only='after one successful commit inside an artificial part',reported_committed=failure['any_committed_rows'],
 actual_sqlite_physical_rows=count,ready_marker_present=False,actual_prepared_reads=0,paid_api=False)
old.write(H/'readback_and_failure_probe.json',evidence)
print(f'C112_REVIEW_VERIFIED read_events=4 failure_counter_reported=0 actual={count} pid={os.getpid()}',flush=True)
