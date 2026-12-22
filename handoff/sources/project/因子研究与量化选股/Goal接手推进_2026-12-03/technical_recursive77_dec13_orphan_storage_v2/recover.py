from pathlib import Path
from types import SimpleNamespace,FunctionType
import sys,os,ast,inspect,json
H=Path(__file__).resolve().parent;G=H.parent
sys.path.insert(0,str(G/'technical_recursive77_two_endpoint_bridge_v2'));import bridge as J
B=J.B;Q=B.H;OLD=Q/'scopes/block_240';AUD=G/'technical_recursive77_dec13_orphan_source_audit_v2';DAY='2024-12-13'
for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[k]='2'
def budget(p):
 x=B.budget(p);return B.A.A.BudgetMetadata(p['id'],x.master_pin,x.roots+(H,AUD,G/'technical_recursive77_dec13_orphan_storage_v1'),x.adopted_payloads,x.output_cap,x.disk_reserve)
def guard(p):return B.A.A.stat_budget(budget(p))
def total(p):
 x=budget(p);files={}
 for root in x.roots:
  for f in root.rglob('*'):
   if '__pycache__'not in f.parts and f.is_file():files[str(f.resolve())]=f.stat().st_size
 for p,n,sha in x.adopted_payloads:files[str(p)]=p.stat().st_size
 return sum(files.values())
A=SimpleNamespace(**vars(B));A.budget=budget;A.annual_guard=guard;A.total_bytes=total

def gate(scope,p):
 for ref in B.doc(H/'RELEASE.json')['pins']:B.checked(ref)
 root=B.doc(AUD/'ROOT_ORPHAN_SOURCE_ACCEPTANCE.json');assert root
 audit=B.doc(AUD/'AUDIT_RESULT.json');assert(audit['sources'],audit['keys'],audit['producer_native_exit'])==(77,107,-15)and audit['producer_result_absent'];B.checked(audit['old_compute_exit']);e=B.doc(B.checked(audit['old_compute_exit']));assert e['pid']==85031 and e['seconds']==616.2424582919921
 manifest=B.save(scope/'ORPHAN_MANIFEST.json',dict(keys=107,entries=[dict(ready=g['ready'])for g in audit['groups']]));day=B.save(scope/'ORPHAN_DAY.json',dict(day=DAY,manifest=manifest));made=dict(days=[dict(day=DAY,receipt=day)])
 source=dict(kind='ROOT_ADOPTED_FAILED_NATIVE_COMPLETE_ORPHAN_SOURCE_NOT_COMPUTE0',root_adoption=B.pin(AUD/'ROOT_ORPHAN_SOURCE_ACCEPTANCE.json'),audit=B.pin(AUD/'AUDIT_RESULT.json'),launch=audit['old_compute_launch'],exit=audit['old_compute_exit'],failed_seconds=e['seconds'],failed_raw_preserved=True)
 return made,Path(audit['old_compute_exit']['path']).parent,source

def main():
 full,_=B.scope(OLD,False);p,_=B.view(OLD/'days'/DAY,False);scope=H/'scopes/block_240';kind=sys.argv[1];guard(full)
 if kind=='storage':
  f,proof=J.cold_function(A,gate);r=f(scope/'days'/DAY,p);B.save(scope/'days'/DAY/'STORAGE_RESULT.json',r)
 elif kind=='merge':
  M=B.load(Q/'merge.py','_orphan_original_merge');f=FunctionType(M.merge.__code__,M.merge.__globals__|dict(api=A),M.merge.__name__);r=f(scope,full);B.save(scope/'BLOCK_STORAGE_RESULT.json',r)
 else:raise AssertionError('NO_COMPUTE_ENTRY')
 guard(full)
if __name__=='__main__':main()
