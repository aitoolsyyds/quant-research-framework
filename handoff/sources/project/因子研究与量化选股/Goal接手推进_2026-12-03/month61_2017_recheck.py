"""Independent sidecar recheck; preserve check001 and successful compute001."""
import ast,hashlib,json,os,sys
from pathlib import Path
OUT=Path(__file__).resolve().parent/'month61_2017_recheck'
ROOT=OUT.parent.parent/'本地自动流水线_2026-12-03'
HOME=ROOT/'month61_execution_E_v1';PIPE=ROOT
scope='month61.14.2017';phase='check'
node=json.loads((HOME/(scope+'.native_plan.json')).read_bytes())
source=HOME/'remaining_entry.py';raw=source.read_bytes()
assert hashlib.sha256(raw).hexdigest()==json.loads((OUT/'source_pin.json').read_text())['sha256']
# Frozen binding setup only. No live-worker claim is fabricated or rewritten.
sys.path.insert(0,str(PIPE/'month61_first_batch_adoption_v1'))
import annual_entry as first
import annual
bucket,year=annual.scope_slot(scope)
from controls import bound,doc,read
sys.path.insert(0,str(PIPE/'scheduler_v2'))
from processes import process_identity
assert process_identity(os.getpid()) is not None
scope_root=HOME/'native_state/attempts'/scope
old=json.loads((scope_root/'check-001/exit.json').read_text())
assert old['native_exit']==-15 and old['phase']=='check'
assert all(process_identity(p) is None for p in [old['pid'],old['supervisor_pid']])
compute=json.loads((scope_root/'compute-001/exit.json').read_text())
assert compute['native_exit']==0 and compute['reason'] is None
# Separate directory is used so native compute-001 closure stays discoverable.
directory=scope_root/'check-003-sidecar';directory.mkdir()
receipt=directory/'independent_receipt.json'
start=raw.decode().index('adoption = node["execution_scope"]')
end=raw.decode().index('\nenv = dict(task=scope')
code=raw.decode()[start:end]
exec(compile(code,str(source)+':frozen_binding_only','exec'),globals())
env=dict(task=scope,identity=node['identity'],mode='fresh',index=3,directory=directory,receipt=receipt,settled_compute=1)
out=Path(node['task']['outputs'][0]);assert out==HOME/'runs'/scope
annual.independent(scope,out,env,adoption,policy,loaded)
result=json.loads(receipt.read_text());counts=result['observed']['counts']
assert result['status']=='passed' and result['complete'] is True and result['task_identity']==node['identity']
assert counts['numeric']['checked']==counts['numeric']['expected']==1464
assert counts['structure']['checked']==counts['structure']['expected']
report=dict(status='ISOLATED_INDEPENDENT_RECHECK_PASSED_NOT_SCHEDULER_ADOPTED',pid=os.getpid(),process_identity=process_identity(os.getpid()),source_sha256=hashlib.sha256(raw).hexdigest(),prior_failure_preserved=True,production_recomputed=False,receipt=str(receipt),receipt_sha256=hashlib.sha256(receipt.read_bytes()).hexdigest(),counts=counts,effects=False,limitations=['Frozen output identity retained; this is separate actual sidecar execution, not scheduler check-002 claim','All structure and prespecified numerical samples only'])
(OUT/'result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2))
print(json.dumps(report,ensure_ascii=False),flush=True)
