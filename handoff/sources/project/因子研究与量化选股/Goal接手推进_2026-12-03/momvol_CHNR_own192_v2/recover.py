from pathlib import Path
import sys,os,json,hashlib,importlib.util,gzip,ast,collections
from datetime import datetime
import numpy as np
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;G=H.parent;I=G/'momvol_CHNR_extension_input_v1';V=G/'reference_pool_CHNR_qualification_materialized_v4';F=G/'firmage_real_context_v2'
for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[k]='2'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
def pin(p):p=Path(p);return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def checked(r):p=Path(r['path']);assert pin(p)==r;return p
def save(name,r):(H/name).write_text(json.dumps(r,indent=2,default=str));return pin(H/name)
def main():
 phase=sys.argv[1];assert sys.argv[2]=='momvol.CHNR.own192';readyref=pin(I/'runs/bucket15/INPUT_READY.json');ready=doc(checked(readyref));assert doc(I/'ROOT_INPUT_ACCEPTANCE.json');monthly=doc(V/'monthly/READY.json');axis=np.load(checked(monthly['axis']),allow_pickle=False);printkeys=axis.files;ids=axis['native'];col=list(ids).index(119247);nodes={};rasterpins=[]
 for month in doc(G/'momvol_CHNR_month_input_QA_v1/PRESPECIFIED_192.json')['months']:
  period=month.replace('-','');r=monthly['nodes']['DELAYED:'+period];p=V/'monthly'/r['part']/'raster.npz'
  with np.load(p,allow_pickle=False)as z:assert int(z['state'][r['index'],col])==1
  nodes[period]=dict(qualification_node=r['node']);rasterpins.append(pin(p))
 if phase=='prepare':
  observed=[]
  for kind in ['prefix','monthly_extension']:observed+=pq.read_table(checked(ready[kind]),filters=[('permaticker','=',119247)],use_threads=False).to_pylist()
  observed.sort(key=lambda r:r['month']);assert len(observed)==337
  age=load(F/'real_context.py','_chnr_original_fact_math');tree=ast.parse((F/'recover.py').read_text());loop=next(n for n in ast.walk(tree)if isinstance(n,ast.For)and ast.unparse(n.target)=='n'and ast.unparse(n.iter)=='ids');body=ast.Module(body=[loop],type_ignores=[]);ns=dict(ids=[119247],rows_by_native={119247:observed},months=sorted(nodes),states=np.ones((192,1),dtype=np.uint8),indices={119247:0},metadata=nodes,old={},age=age,hashlib=hashlib,json=json,ready_ref=readyref,reuse={'old_values':None},totals=collections.Counter(),mathematical_calls=0,reused_count=0,records=[])
  exec(compile(body,str(F/'recover.py')+':original_single_native_fact_loop','exec'),ns);facts=ns['records'];assert len(facts)==192;save('FACTS.json',facts);save('RAW_MONTHS.json',observed)
  scope=doc(G/'momvol_own_filter_v2/SCOPE_15.json');scope.update(targets={'119247':[m[:4]+'-'+m[4:]for m in sorted(nodes)]},clocks={m[:4]+'-'+m[4:]:r['qualification_node']['asof_at']for m,r in nodes.items()});scope['source_inputs']=scope['source_inputs']|dict(monthly_input_ready=readyref,firmage_fact_partition=pin(H/'FACTS.json'),monthly_inputs={k:ready[k]for k in ['prefix','monthly_extension']});save('SCOPE.json',scope);save('PREPARED.json',dict(keys=192,facts=pin(H/'FACTS.json'),raw=pin(H/'RAW_MONTHS.json'),scope=pin(H/'SCOPE.json'),input_adoption=pin(I/'ROOT_INPUT_ACCEPTANCE.json'),qualification=pin(V/'READY.json'),rasters=list({x['path']:x for x in rasterpins}.values()),factor_calls=0));return
 pre=doc(H/'PREPARED.json');facts=doc(checked(pre['facts']));raw=doc(checked(pre['raw']));scope=doc(checked(pre['scope']));origin=doc(I/'UPPER_ORIGIN_BINDING.json');origin=dict(native=119247,first_project_source_date=origin['first_project_source_date'],namespaces=[1],source_pins=[pin(I/'UPPER_ORIGIN_BINDING.json')]);sys.path.insert(0,str(G/'momvol_own_filter_v2'));interface=load(G/'momvol_own_filter_v2/interface.py','_chnr_original_own_interface')
 # JSON persistence preserves source dates as ISO strings; original admit_case requires date values.
 from datetime import date
 for r in raw:
  for k in ['first_observed_date','last_observed_date','vendor_history_origin']:r[k]=date.fromisoformat(r[k])
 if phase=='expected':
  assert not(H/'PRODUCED.json').exists();rows=[interface.oracle_case(f,raw,scope,origin,artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True)for f in facts];save('EXPECTED.json',rows);save('EXPECTED_READY.json',dict(expected=pin(H/'EXPECTED.json'),prepared=pin(H/'PREPARED.json'),before_producer=True));return
 if phase=='produce':
  checked(doc(H/'EXPECTED_READY.json')['expected']);rows=[interface.producer_case(f,raw,scope,origin,artifact_pins_verified=True,complete_native_bundle_verified=True,upper_sidecar_verified=True)for f in facts];save('PRODUCED.json',rows);return
 if phase=='check':
  expected=doc(checked(doc(H/'EXPECTED_READY.json')['expected']));made=doc(H/'PRODUCED.json');assert len(expected)==len(made)==192
  for f,e,p in zip(facts,expected,made,strict=True):assert(e['native'],e['month'])==(p['native'],p['month'])==(f['native'],f['month'])and e['state_candidate']==p['state_candidate']and e['admitted_prefix']==p['input_admission'];assert p['qcut_calls']==p['formal_credit']==p['return_zero_fill_calls']==0
  save('CHECK.json',dict(status='ALL192_ORIGINAL_OWN_GATE_INDEPENDENT_INTEGER_ORACLE_MATCH',keys=192,counts=dict(collections.Counter(x['state_candidate']for x in made)),observed_count_min=min(f['observed_prefix_count']for f in facts),observed_count_max=max(f['observed_prefix_count']for f in facts),expected=pin(H/'EXPECTED.json'),produced=pin(H/'PRODUCED.json'),prepared=pin(H/'PREPARED.json'),factor_calls=0,formal_credit=0));return
 raise AssertionError(phase)
if __name__=='__main__':main()
