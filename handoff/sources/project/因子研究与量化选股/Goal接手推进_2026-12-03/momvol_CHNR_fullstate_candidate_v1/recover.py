from pathlib import Path
from collections import Counter
import sys,os,json,gzip,hashlib,importlib.util
from datetime import datetime
import numpy as np
H=Path(__file__).resolve().parent;G=H.parent;V=G/'reference_pool_CHNR_qualification_materialized_v4';N=G/'momvol_CHNR_own192_v2';OLD=G/'momvol_final_state_context_candidate_v2'
for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[k]='2'
def pin(p):p=Path(p);return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def doc(p):return json.loads(Path(p).read_text())
def checked(r):p=Path(r['path']);assert pin(p)==r;return p
def save(n,r):(H/n).write_text(json.dumps(r,indent=2));return pin(H/n)
def rows(ref):
 with gzip.open(checked(ref),'rt')as f:
  for line in f:yield json.loads(line)
def write(name,it):
 count=0;states=Counter();seen=set()
 with gzip.open(H/name,'wt')as f:
  for r in it:
   key=r['native'],r['month'];assert key not in seen;seen.add(key);f.write(json.dumps(r,separators=(',',':'),ensure_ascii=False)+'\n');count+=1;states[r['state']]+=1
 assert count==489869;return dict(output=pin(H/name),keys=count,counts=dict(states))
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m

def masks():
 ready=doc(V/'monthly/READY.json');axisref=ready['axis'];axis=np.load(checked(axisref),allow_pickle=False)['native'];ix={int(n):i for i,n in enumerate(axis)};assert len(ix)==21052;out={};arrays={};parts={};refs={}
 for period in [f'{y}{m:02d}'for y in range(2010,2026)for m in range(1,13)]:
  node=ready['nodes']['DELAYED:'+period];path=V/'monthly'/node['part']/'raster.npz'
  if node['part']not in parts:
   with np.load(path,allow_pickle=False)as z:parts[node['part']]=z['state'].copy()
   refs[str(path)]=pin(path)
  row=parts[node['part']][node['index']];a={int(k):int(v)for k,v in zip(*np.unique(row,return_counts=True))};b=Counter(map(int,row));assert a==dict(b);assert a.get(0,0)==node['census']['UNKNOWN']and a.get(1,0)==node['census']['ELIGIBLE']and a.get(2,0)==node['census']['EXCLUDED'];assert a[0]>0 and int(row[ix[119247]])==1
  month=period[:4]+'-'+period[4:];arrays[month]=row;out[month]=dict(node='DELAYED:'+period,index=node['index'],raster=refs[str(path)],qualification_node=node['node'],state_counts=node['census'],unknown=a[0])
 return out,ix,arrays,axisref,list(refs.values())

def generated(expected):
 sys.path.insert(0,str(OLD));C=load(OLD/'context.py','_CHNR_original_final_canonical');m,axis,arrays,axisref,_=masks();root=doc(G/'momvol_final_state_finish_v2/ROOT_FINAL_STATE_ACCEPTANCE.json');oldref=root['expected']if expected else root['output'];newfacts=doc(N/'FACTS.json');newanswers=doc(N/('EXPECTED.json'if expected else'PRODUCED.json'));scope=doc(N/'SCOPE.json');sys.path.insert(0,str(G/'momvol_own_bound_full_v1'));S=load(G/'momvol_own_bound_full_v1/shared.py','_CHNR_original_own_canonical');meta=load(G/'momvol_own_bound_full_v1/metadata.py','_CHNR_original_independent_metadata')
 Fmask=C.helpers()[2];qversion=doc(V/'READY.json')['qualification_version'];qbinding=pin(V/'QUALIFICATION_BINDING.json');oldrootref=pin(G/'momvol_final_state_finish_v2/ROOT_FINAL_STATE_ACCEPTANCE.json')
 def finish(r,lineage):
  month=r['month'];q=Fmask.ownmask(r['native'],month,r['signal_available_at'],m,axis,arrays)
  assert datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(r['signal_available_at']);route=C.expected_route(r['state_candidate'],m[month]['unknown'])if expected else C.producer_state(r['state_candidate'],m[month]['unknown']);out=C.canonical(r,route,m[month],q,lineage,axisref);out.update(context_version='REAL_MOMVOL_V4_CANDIDATE489869_REBIND_V1',qualification_version=qversion,qualification_source_binding=qbinding,qualification_globally_deployed=False,old_frozen_results_preserved=True);return out
 for line,row in enumerate(rows(oldref)):
  assert row['native']!=119247;r=dict(row);r.update(state_candidate=row['input_state_candidate'],reason=row['input_reason'],project_version=row['input_project_version'],context_version=row['input_context_version']);yield finish(r,dict(route='ADOPTED_OLD_CANONICAL_OWN_INHERITANCE_NO_GATE_RERUN',old_canonical=root['output'],old_independent_expected=root['expected'],line=line,old_root=oldrootref,new_gate_calls=0))
 for line,(fact,answer)in enumerate(zip(newfacts,newanswers,strict=True)):
  bundle=dict(fact=fact,origin=dict(native=119247,first_project_source_date='1997-12-31',namespaces=[1],source_pins=[pin(G/'momvol_CHNR_extension_input_v1/UPPER_ORIGIN_BINDING.json')]),scope=pin(N/'SCOPE.json'),source_fact=dict(artifact=pin(N/'FACTS.json'),line=line))
  r=meta.expected_canonical(bundle,answer,scope)if expected else S.canonical(fact,answer,bundle);yield finish(r,dict(route='NEW192_ROOT_ADOPTED_OWN_NO_GATE_RERUN',own_root=pin(N/'ROOT_OWN_ACCEPTANCE.json'),new_gate_calls=0,line=line))

def main():
 phase=sys.argv[1];assert sys.argv[2]=='momvol.CHNR.full489869';assert doc(N/'ROOT_OWN_ACCEPTANCE.json');m,axis,arrays,ar,refs=masks()
 if phase=='prepare':save('MASK_QA.json',dict(months=192,axis=ar,rasters=refs,unknown_min=min(r['unknown']for r in m.values()),unknown_max=max(r['unknown']for r in m.values()),fullmask_counts_dual_method=True,own_null_priority='Original independent oracle and producer own SOURCE_NULL before pool unknown',qualification_deployed=False,formal_credit=0));return
 if phase=='expected':assert not(H/'PRODUCED.json').exists();r=write('EXPECTED.jsonl.gz',generated(True));save('EXPECTED_READY.json',r);return
 if phase=='produce':checked(doc(H/'EXPECTED_READY.json')['output']);r=write('STATES.jsonl.gz',generated(False));save('PRODUCED.json',r);return
 if phase=='check':
  a=doc(H/'EXPECTED_READY.json');b=doc(H/'PRODUCED.json');seen=set();counts=Counter();old=Counter();new=Counter()
  for e,r in zip(rows(a['output']),rows(b['output']),strict=True):
   assert e==r;key=r['native'],r['month'];assert key not in seen;seen.add(key);counts[r['state']]+=1;(new if r['native']==119247 else old)[r['state']]+=1;assert r['actual_published_at']is r['actual_available_at']is r['value']is None and r['factor_usable']is False and r['project_return_policy']=='STRICT_PRICE_INDEX6_NO_RETURN_ZERO_FILL'and r['return_zero_fill_calls']==0
  assert len(seen)==489869 and sum(new.values())==192 and old==Counter(HELD=425754,SOURCE_NULL=63923);save('CHECK.json',dict(status='FULL489869_CANONICAL_KEYS_STATES_CLOCK_METADATA_INDEPENDENT_EXPECTED_MATCH',keys=len(seen),counts=dict(counts),old_counts=dict(old),new_counts=dict(new),expected=a['output'],output=b['output'],all_keys_independent_arithmetic=False,finite_arithmetic_cases=0,usable_factors=0,full_reference_pool_confirmed=False,formal_credit=0));return
 raise AssertionError(phase)
if __name__=='__main__':main()
