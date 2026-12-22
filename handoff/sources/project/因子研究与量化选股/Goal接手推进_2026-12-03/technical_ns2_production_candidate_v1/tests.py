"""No quotes/engine/oracle/production: exact factory and metadata regression cases."""
import sys,ast,tempfile,json
from pathlib import Path
from types import SimpleNamespace
import production as p
calls=[]
def deny(event,args):
 if event=='open'and isinstance(args[0],(str,bytes))and Path(args[0]).suffix in['.parquet','.npy','.npz']:raise PermissionError('ARTIFICIAL_TEST_NO_PAYLOAD')
sys.addaudithook(deny)
# All four namespaces/split target geometries, source native0 receipt bindings.
rows=[]
for b in[27,30]:
 for y in['2024','2025']:
  for mode in['ns1','ns2']:
   s,t,pre,e=p.expected_binding(p.EXPECTED/'scopes'/f'bucket_{b}'/y/mode)
   assert len(pre['catalog_components'])==316
   rows.append(dict(bucket=b,year=y,mode=mode,natives=len(t['targets']),keys=t['component_keys'],cases=pre['sample_cases']))
for args in[(8,'2024','ns2'),(27,'2023','ns2'),(27,'2024','ns3')]:
 try:p.scope_path(*args)
 except ValueError:pass
 else:raise AssertionError('scope guard')
# Whole split scopes recombine exact original targets; no qualification re-selection.
for b in[27,30]:
 for y in['2024','2025']:
  scopes=[p.scope_path(b,y,mode)for mode in['ns1','ns2']];targets=[p.doc(z/'TARGETS.json')['targets']for z in scopes]
  assert not(set(targets[0])&set(targets[1]));assert p.digest(targets[0]|targets[1])==p.doc(scopes[1]/'SCOPE_READY.json')['full_target_sha256']
# Adopted factory closure contract and Book binding: pure stub, no frozen runtime invocation.
sys.path.insert(0,str(p.CANDIDATE));context=p.load(p.CANDIDATE/'context.py','context')
class Producer:
 KEY=('day',);STC_PROFILE='fixture';D74Boundary=None
 def frozen_base(self):return SimpleNamespace(runtime=lambda req:None)
 def clip(self,*a,**k):raise AssertionError('not called')
 def digest(self,x):return p.digest(x)
PRODUCER=Producer();Book=object()
def run(req,out,**kw):raise AssertionError('NO_FORMULA_RUN')
original=SimpleNamespace(PRODUCER=PRODUCER,run=run)
ctx=SimpleNamespace(frame_boundary=lambda *a:None)
annual,base=p.factory(original,Book,ctx)
assert callable(annual.run)and original.Book is Book and callable(base.runtime)
# Test original checker adaptation exact sites without calling its decoder.
source=p.GOAL.parent/'本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1/entry.py'
raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='check_product');code=ast.get_source_segment(raw,node)
assert code.count('    wanted=16 if len(targets)==1 else 56')==1
assert code.count('                k=tuple(row[x] for x in PRODUCER.KEY)')==1
import collect
for mode in['ns1','ns2']:assert callable(collect.native_verifier(mode)[0])
request_cases=[]
for b in[27,30]:
 for y in['2024','2025']:
  own=p.scope_path(b,y,'ns2');job,=p.doc(own/'QUEUE.json')['jobs'];req=p.doc(p.checked(job['request']));manifest=p.doc(p.checked(req['ns2_input_manifest']))
  assert req['rss_cap']==1<<30 and req['threads']==2 and req['chunk_days']==req['endpoint_block']==4
  assert job['maximum_native_segments']==(job['blocks']+11)//12
  assert req['input_manifest_sha256']==req['ns2_input_manifest']['sha256']and manifest['target_sha256']==req['target_sha256']
  assert req['calendar']['sha256']==p.doc(own/'SCOPE_READY.json')['calendar']['sha256']
  request_cases.append(dict(bucket=b,year=y,native=job['native'],keys=job['keys'],blocks=job['blocks'],segments=job['maximum_native_segments']))
result=dict(request_cases=request_cases,collector_source_compilations=2,status='ARTIFICIAL_AND_REAL_METADATA_ONLY_PASSED',scopes=rows,scope_negative_cases=3,factory_closure_cases=1,checker_site_cases=2,quote_payload_reads=0,oracle_calls=0,production_calls=0,formal_credit=0)
print(json.dumps(result))
