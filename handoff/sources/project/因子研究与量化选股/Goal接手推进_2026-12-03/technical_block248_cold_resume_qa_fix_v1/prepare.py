"""Published metadata/pin/recursive code-name closure fixtures only. No real coldQA."""
from pathlib import Path
from collections import Counter
from types import SimpleNamespace
from contextlib import ExitStack
from datetime import datetime
import json,gzip,heapq,hashlib,sys,builtins
from resume_helper import compile_resume,audit,readonly_function
H=Path(__file__).resolve().parent;G=H.parent;A=G/'technical_block248_composite_assembly_v1'
def pin(path):
 b=path.read_bytes();return dict(path=str(path),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def save(path,v):
 with path.open('x')as f:json.dump(v,f,indent=2)
 return pin(path)
if __name__=='__main__':
 old=json.loads((A/'PLAN.json').read_text());commit=A/'isolated/109467/block_248/COMMIT.json';cm=json.loads(commit.read_text());window=pin(commit.parent.parent/'coordinate_window.parquet');assert all(window[k]==old['window'][k]for k in ['bytes','sha256'])and cm['window']==window
 target=json.loads(Path(old['targets']['path']).read_text());req=json.loads((G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1/requests/109467.json').read_text());binding=dict(schedule=req['target_sha256'],input=req['input_manifest_sha256'],mode='prepared_real',format='NATIVE_SHARED_COMPACT_V1',chunk_days=4,scope=[109467]);assert json.loads(Path(old['original_scope']['path']).read_text())==binding;metadata=dict(binding=binding,native=109467,dates=target['targets']['109467'][248:252],window=window);assert all(cm[k]==v for k,v in metadata.items())and cm['keys']==1264
 phase=A/'native/composite.block248.109467';e=json.loads((phase/'assemble.exit.json').read_text());l=json.loads((phase/'assemble.launch.json').read_text());assert e['native_exit']==1 and e['source']=='OWN_SUBPROCESS_WAIT'and e['pid']==l['pid']==49487 and e['identity']==l['identity']
 source=json.loads(Path(cm['composite_source_manifest']['path']).read_text());refs={r['path']:r for r in old['source_pins']}
 for path in [A/'RELEASE.json',A/'PLAN.json',A/'CODE_RELEASE.json',A/'recover.py',A/'bridge.py',phase/'assemble.exit.json',phase/'assemble.launch.json',phase/'assemble.log',commit,Path(cm['composite_source_manifest']['path'])]:r=pin(path);refs[r['path']]=r
 for r in list(cm['tables'].values())+[window]:refs[r['path']]=r
 for inputs in source['sources'].values():
  for item in inputs:
   refs[item['ref']['path']]=item['ref']
   if 'source_ready'in item:refs[item['source_ready']['path']]=item['source_ready']
 annual=G.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1/annual.py';catalog=json.loads(Path(req['component_catalog']['path']).read_text());grid={(d,'SHARADAR:109467',r['source_id'],c)for d in metadata['dates']for r in catalog['sources']for c in r['components']};assert len(grid)==1264
 # Namespace fixtures use deferred opaque codec/Book/Window/Reader: no Parquet data decoded here.
 def deferred(*a,**k):raise AssertionError('REAL_COLD_QA_NOT_AUTHORIZED_IN_PREPARE')
 ns=dict(json=json,Counter=Counter,need=deferred,metadata=metadata,dest=commit.parent,codec=object(),book=object(),win=object(),read_committed=deferred,grid=grid,core=SimpleNamespace(pin=pin));fn,proof=compile_resume(annual,ns)
 required=set(proof['namespace_audit']['load_globals'])-set(vars(builtins));negatives=[]
 for name in sorted(required):
  missing=dict(ns);missing.pop(name,None)
  try:audit(fn.__code__,missing)
  except ValueError as error:negatives.append(dict(missing=name,error=str(error)))
  else:raise AssertionError('GLOBAL_NOT_GUARDED:'+name)
 iterator,iteratorproof=readonly_function(A/'recover.py','iter_day',dict(ExitStack=ExitStack,gzip=gzip,json=json,heapq=heapq,datetime=datetime,checked=deferred))
 result=dict(status='EXISTING_PUBLISHED_METADATA_AND_ALL_RECURSIVE_LOAD_GLOBAL_FREEVAR_CLOSURE_FIXTURES_PASS_NO_COLDQA',namespace=proof,iterator_namespace=iteratorproof,missing_each_required_global_rejected=negatives,functions_called=0,reader_calls=0,encode_calls=0,factor_calls=0)
 save(H/'PREPARED.json',result)
 plan=dict(status='COLD_RESUME_FINAL_QA_PREPARED_ORIGINAL_ASSEMBLY1_PRESERVED',pins=list(refs.values()),commit=pin(commit),local_window=window,source_manifest=cm['composite_source_manifest'],original_plan=pin(A/'PLAN.json'),original_assembly_exit=pin(phase/'assemble.exit.json'),original_assembly_launch=pin(phase/'assemble.launch.json'),annual_source=pin(annual),metadata=metadata,keys=1264,original_samples=4,old_assembly_native_exit=1,real_coldQA_started=False)
 save(H/'PLAN.json',plan)
 for path in H.glob('*.py'):compile(path.read_text(),str(path),'exec')
 save(H/'CODE_RELEASE.json',dict(pins=[pin(path)for path in sorted(H.glob('*.py'))]))
 for r in refs.values():assert pin(Path(r['path']))==r
 assert not(H/'native').exists()and not(H/'QA_RESULT.json').exists()and not(H/'ROOT_COLD_QA_SELECTION.json').exists();print(json.dumps(dict(status=result['status'],globals=sorted(required),negative_globals=len(negatives),source_pins=len(refs),real_qa_calls=0)))
