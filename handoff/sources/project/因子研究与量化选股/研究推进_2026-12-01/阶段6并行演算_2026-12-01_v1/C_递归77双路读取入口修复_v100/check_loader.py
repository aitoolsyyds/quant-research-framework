"""Execute the inherited production loader on a synthetic typed Parquet file only."""
from datetime import date,datetime,timezone
from pathlib import Path
from types import SimpleNamespace
import builtins,json,os,symtable,sys
import pyarrow as pa
import pyarrow.parquet as pq

from entry import HOME,load_worker,sha256
worker=load_worker()
p,d,u,buckets,meta=worker.set_up()
runner=sys.modules['bucket_run']
tree=symtable.symtable(Path(runner.__file__).read_text(),runner.__file__,'exec')
unbound=set()
def visit(t):
    for s in t.get_symbols():
        name=s.get_name()
        if s.is_global() and s.is_referenced() and name not in vars(runner) and not hasattr(builtins,name):
            unbound.add(name)
    for child in t.get_children():
        visit(child)
visit(tree)
assert not unbound,unbound
scratch=HOME/'artificial_actual_loader'
scratch.mkdir(exist_ok=False)
day=date(2020,12,31)
known=datetime(2021,1,4,21,tzinfo=timezone.utc)
tb=pa.table(dict(native_security_id=[65],date=pa.array([day],type=pa.date32()),
           assumed_available_at=[known],published_at=pa.array([None],type=pa.timestamp('us',tz='UTC')),
           available_at=pa.array([None],type=pa.timestamp('us',tz='UTC'))))
parent=scratch/'ARTIFICIAL_CACHE.parquet'
pq.write_table(tb,parent)
raw=parent.read_bytes()
pin=dict(path=str(parent),bytes=len(raw),sha256=sha256(raw).hexdigest())
table=pq.read_table(pa.BufferReader(raw))
frame=dict(native=65,source_group=0,cache_rg=0,rows=1,frame_hash=u.frame.frame_digest(table))
bucket=dict(bucket=1,targets=[dict(native=65,start=day.isoformat(),end=day.isoformat(),frames=[[0,0]])],
            parts=[dict(pin=pin,frames=[frame])],encoded_bytes_upper=len(raw),expected_keys=107)
scope=worker.context(u,bucket)
class FixtureReachedAfterLoader(Exception):
    pass
# This deliberately finishes the public test before real native computation.
def stop_after_read(root,payload,binding):
    assert set(payload)=={65} and payload[65][0]['assumed_available_at']==known
    assert binding['cache_inputs']==[pin] and binding['native_ids']==[65]
    raise FixtureReachedAfterLoader('ARTIFICIAL_TYPED_FRAME_REACHED_CHECKPOINT')
scope.ck=SimpleNamespace(save=stop_after_read)
try:
    worker.real(scope,scratch,'ARTIFICIAL_C100',False)
except FixtureReachedAfterLoader:
    pass
else:
    raise AssertionError('fixture should stop before kernel')
lines=[json.loads(x) for x in (scratch/'run1/read_ledger.jsonl').read_bytes().splitlines()]
assert [x['event'] for x in lines]==['STARTED','RETURNED'] and all(x['path']==str(parent) for x in lines)
assert lines[1]['sha256']==pin['sha256'] and lines[1]['bytes']==pin['bytes']
assert 'ARTIFICIAL_TYPED_FRAME_REACHED_CHECKPOINT' in (scratch/'run1_failure.json').read_text()
assert not (scratch/'run1/result.json').exists()
report=dict(pid=os.getpid(),resolved_globals=['Path','read'],remaining_unbound_globals=[],
  actual_inherited_loader_used=True,synthetic_reads=1,synthetic_read_bytes=len(raw),
  true_prepared_reads=0,ordered_start_return=True,frame_digest_checked=True,checkpoint_boundary_reached=True,
  production_kernel_called=False)
(HOME/'loader_check.json').write_text(json.dumps(report,indent=2)+'\n')
print(report,flush=True)
