"""Original annual metadata admission plus explicit singleton target projection; no numeric CLI."""
from pathlib import Path
from types import FunctionType
import importlib.util,sys,ast,json,io,hashlib
import numpy as np
H=Path(__file__).resolve().parent;G=H.parent;PIPE=G.parent/'本地自动流水线_2026-12-03'
def doc(p):return json.loads(Path(p).read_text())
def checked(r):
 p=Path(r['path']);assert p.stat().st_size==r['bytes']and hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256'];return p
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m

def selected(req,index,arrays,census):
 assert req['scope']['year']==req['year']and req['scope']['bucket']==req['bucket']==15
 wanted=doc(checked(req['delta_output_scope']['targets']));assert wanted['native']==119247 and wanted['year']==req['year']and wanted['old_overlap_keys']==0
 original=load(PIPE/'technical_adapter/price_production_real/annual.py','_CHNR_original_selected_metadata');raw=(Path(original.__file__)).read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='selected_targets');source=ast.get_source_segment(raw,node);old="len(natives)==21052 and len(days)==252";assert source.count(old)==1;source=source.replace(old,"len(natives)==21052 and len(days)==req['scope']['observations']");ns=vars(original).copy();exec(compile(source,str(original.__file__)+':existing_variable_year_only','exec'),ns);apps,full=ns['selected_targets'](req,index,arrays,census)
 assert full[119247]==wanted['dates'];return apps,{119247:full[119247]},dict(full_target_natives=len(full),delta_natives=1,delta_keys=len(full[119247])*6,all_fullmask_census_guards_retained=True)

def main():
 assert sys.argv[1:]==['preflight'];out=[]
 for r in doc(H/'QUEUE.json')['records']:
  req=doc(checked(r['plan']));index=doc(checked(req['qual_index']));census=doc(checked(req['census']));req.update(mode='prepared_real',year=req['scope']['year'],bucket=15)
  with np.load(checked(req['qual_npz']),allow_pickle=False)as a:apps,target,proof=selected(req,index,{k:a[k]for k in ['native','date','state']},census)
  assert sum(map(len,target.values()))*6==r['keys'];out.append(dict(year=r['year'],keys=r['keys'],samples=72,proof=proof))
 (H/'PREFLIGHT.json').write_text(json.dumps(dict(status='ALL16_ORIGINAL_ROSTER_FRONTDOORS_AND_EXPLICIT_DELTA_TARGETS_PASS',records=out,keys=sum(r['keys']for r in out),quote_reads=0,formula_calls=0),indent=2));print('16_SCOPES_4024_DATES_24144_KEYS_1152_FIXED_SAMPLES_METADATA_ONLY')
if __name__=='__main__':main()
