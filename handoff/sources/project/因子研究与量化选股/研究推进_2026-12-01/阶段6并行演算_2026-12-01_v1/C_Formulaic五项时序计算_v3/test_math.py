from pathlib import Path
from fractions import Fraction
import json,math,random
from operators import Production,IDS
from oracle import SourceASTOracle
H=Path(__file__).resolve().parent
specs=json.loads((H/'contract.json').read_text())['specs'];issues=[];checked=0;scenarios=[]
for mode in ['varying','constant','ties','gap','missing_high','missing_volume','unit_gap','all_missing','zero_volume','high_offset','large_scale','tiny_scale']:
 rng=random.Random(371);data={};units={(p,t):True for p in range(3)for t in range(25)};pools=[list(range(3))for t in range(25)]
 for p in range(3):
  for t in range(25):
   c=10+(rng.randrange(30)/10);o=c+rng.randrange(-3,4)/10;h=max(c,o)+1;l=min(c,o)-1;v=10+rng.randrange(20)
   if mode=='constant':o,h,l,c,v=10,11,9,10,30
   if mode=='ties':o,h,l,c,v=10+t%3,14,9,11,10+t%2
   if mode=='zero_volume':v=0
   if mode=='high_offset':o,h,l,c= [x+1e12 for x in [o,h,l,c]]
   if mode=='large_scale':o,h,l,c=[x*1e90 for x in [o,h,l,c]]
   if mode=='tiny_scale':o,h,l,c=[x*1e-90 for x in [o,h,l,c]]
   row=[o,h,l,c,v]
   if mode=='missing_high'and t==18:row[1]=None
   if mode=='missing_volume'and t==19:row[4]=None
   if mode=='unit_gap'and t==20:units[p,t]=False
   if mode=='all_missing'or(mode=='gap'and t==18):continue
   data[p,t]=tuple(row)
 prod=Production(data,pools,units)
 for endpoint in [0,8,9,10,18,19,24]:
  a=prod.compute(endpoint);oracle=SourceASTOracle(data,pools,units);b=oracle.compute(specs,endpoint)
  for sid in IDS:
   for p in pools[endpoint]:
    x,y=a[sid][p],b[sid][p];checked+=1
    ok=(x is None)==(y is None)
    if x is not None and y is not None:ok=ok and abs(float(x)-float(y))<=1e-12+1e-10*abs(float(y))
    if not ok:issues.append({'scenario':mode,'endpoint':endpoint,'source_id':sid,'native':p,'actual':str(x),'oracle':str(y)})
 scenarios.append(mode)
# Independent literal answers and boundary semantics, not outputs from production-as-oracle.
pools=[[0]for _ in range(20)];units={(0,t):True for t in range(20)}
data={(0,t):(2.,float(t+4),1.,3.,float(t+1))for t in range(20)};q=Production(data,pools,units)
assert q.value('023',0,19)==-2
assert q.value('023',0,18)is None
assert q.value('054',0,0)==Fraction(-64,729)
assert q.value('053',0,9)==Fraction(9,2)
assert q.value('006',0,19)is None # constant open, nonconstant volume
flat={(0,t):(2.,3.,3.,3.,0.)for t in range(20)};q=Production(flat,pools,units)
assert q.value('053',0,19)is None and q.value('054',0,19)is None
assert q.value('023',0,19)==0 # inactive delta branch, constant high
assert q.value('026',0,19)is None # full data, undefined rank correlation
r={'status':'PASS_ARTIFICIAL_ONLY'if not issues else'ISSUES','comparisons':checked,'scenarios':scenarios,'issues':issues,'literal_and_boundary_assertions':8,'real_paid_source_reads':0,'no_production_used_for_AST_expected':True}
(H/'test_result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(r)
assert not issues
