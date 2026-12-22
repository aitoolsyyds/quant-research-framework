"""Independent controller037 formula/mask QA. Production imported only to observe artificial edge behavior."""
from pathlib import Path
from fractions import Fraction as F
import json,math,hashlib,importlib.util,sys,datetime
import numpy as np,pyarrow.parquet as pq
P=Path(__file__).resolve().parent;AREA=P.parents[2];BASE=AREA/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';C=BASE/'C_037独立分量修订_v6';B=BASE/'B_Formulaic018_037审查_v1'
def ranks(v):
 vals=[x for x in v.values()if x is not None];n=len(vals)
 return{p:None if x is None else F(2*sum(a<x for a in vals)+sum(a==x for a in vals)+1,2*n)for p,x in v.items()}
def independent(o,c,ids):
 first={};second={}
 for i,p in enumerate(ids):
  first[p]=None;second[p]=None
  if all(math.isfinite(v)and v>0 for v in o[i,:200])and all(math.isfinite(v)and v>0 for v in c[i,:201]):
   a=[F.from_float(float(o[i,t]))-F.from_float(float(c[i,t]))for t in range(200)];b=[F.from_float(float(c[i,t]))for t in range(1,201)];sx=sum(a);sy=sum(b);v=200*sum(x*y for x,y in zip(a,b))-sx*sy;xx=200*sum(x*x for x in a)-sx*sx;yy=200*sum(y*y for y in b)-sy*sy
   if xx and yy:first[p]=F((v>0)-(v<0))*v*v/(xx*yy)
  if all(math.isfinite(v)and v>0 for v in [o[i,200],c[i,200]]):second[p]=F.from_float(float(o[i,200]))-F.from_float(float(c[i,200]))
 a=ranks(first);b=ranks(second);return{'first_keys':first,'second_keys':second,'rank1':a,'rank2':b,'raw':{p:None if a[p]is None or b[p]is None else a[p]+b[p]for p in ids},'first_denominator':sum(v is not None for v in first.values()),'second_denominator':sum(v is not None for v in second.values())}
def main():
 z=np.load(B/'bounded_review_input_checkpoint.npz',allow_pickle=False);o=z['O'];c=z['CL'];ids=z['pids'].tolist();expected=independent(o,c,ids);run=C/'runs/separate037_checkpoint_regression_v6';rows=pq.read_table(run/'raw_outputs.parquet').to_pylist();assert rows==json.loads((run/'raw_outputs.json').read_text());assert len(rows)==2590 and len({r['native_security_id']for r in rows})==2590
 for r in rows:
  p=r['native_security_id']
  for key,col in [('raw','raw_exact_fraction'),('rank1','rank1'),('rank2','rank2'),('first_keys','first_component_key'),('second_keys','second_component_key')]:
   v=expected[key][p];assert r[col]==(None if v is None else str(v))
  assert r['raw']==(None if expected['raw'][p]is None else float(expected['raw'][p]));assert r['first_denominator']==expected['first_denominator']and r['second_denominator']==expected['second_denominator']
 assert json.loads((run/'exit.json').read_text())['actual_exit']==0
 s=importlib.util.spec_from_file_location('rootobserve037',C/'components.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);close=np.tile(np.arange(300.,501.),(2,1));opens=np.stack([2*close[0],np.full(201,600.)]);edge=[]
 for field,index in [('none',0),('open',200),('open',199),('open',0),('close',200),('close',199),('close',0),('close',50)]:
  a=opens.copy();b=close.copy()
  if field=='open':a[0,index]=np.nan
  if field=='close':b[0,index]=np.nan
  want=independent(a,b,[0,1]);actual=m.calculate(a,b,[0,1]);assert actual==want
  if(field,index)==('open',200):assert want['first_denominator']==2 and want['second_denominator']==1 and want['raw'][1]==F(3,2)
  edge.append({'field':field,'index':index,'match':True})
 result={'at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'status':'ROOT037_FIXED_COMPONENT_MASKS_AND2590_RANKS_MATCH','real_keys':2590,'valid':sum(x is not None for x in expected['raw'].values()),'NULL':sum(x is None for x in expected['raw'].values()),'first_N':expected['first_denominator'],'second_N':expected['second_denominator'],'exact_fields_compared_per_key':5,'independent_real_math_production_imports':0,'artificial_edges':edge,'counterexample_correct_other_raw':'3/2','cache_body_reads':0,'checkpoint_sha256':hashlib.sha256((B/'bounded_review_input_checkpoint.npz').read_bytes()).hexdigest(),'oldfrozenmodified':False};(P/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
