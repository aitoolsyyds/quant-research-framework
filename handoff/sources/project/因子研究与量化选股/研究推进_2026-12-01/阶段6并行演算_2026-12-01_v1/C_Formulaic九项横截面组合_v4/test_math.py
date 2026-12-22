from pathlib import Path
from fractions import Fraction
import json,math,random
from operators import Production,IDS,corr_order,time_rank
from oracle import SourceASTOracle
H=Path(__file__).resolve().parent;specs=json.loads((H/'contract.json').read_text())['specs'];issues=[];checks=0;scenarios=[]
for mode in ['varying','constant','ties','zero_volume','gap','missing_field','unit_gap','all_missing','changing_pool','large_scale','tiny_scale','high_offset']:
 rng=random.Random(456);pools=[list(range(4))for _ in range(30)];data={};units={(p,t):True for p in range(4)for t in range(30)}
 if mode=='changing_pool':pools=[list(range(3))if t%2==0 else[1,2,3]for t in range(30)];pools[-1]=list(range(4))
 for p in range(4):
  for t in range(30):
   c=10+rng.randrange(20)/10;o=c+rng.randrange(-4,5)/10;h=max(c,o)+1;l=min(c,o)-1;v=1+rng.randrange(30)
   if mode=='constant':o,h,l,c,v=10,11,9,10,20
   if mode=='ties':o,h,l,c,v=10,14,9,11+t%2,10+t%2
   if mode=='zero_volume':v=0
   if mode=='large_scale':o,h,l,c=[x*1e40 for x in [o,h,l,c]]
   if mode=='tiny_scale':o,h,l,c=[x*1e-40 for x in [o,h,l,c]]
   if mode=='high_offset':o,h,l,c=[x+1e12 for x in [o,h,l,c]]
   row=[o,h,l,c,v]
   if mode=='missing_field'and t==21:row[1]=None
   if mode=='unit_gap'and t==22:units[p,t]=False
   if mode=='all_missing'or(mode=='gap'and t==23):continue
   data[p,t]=tuple(row)
 prod=Production(data,pools,units)
 for end in [0,8,16,19,24,29]:
  a=prod.compute(end);b=SourceASTOracle(data,pools,units).compute(specs,end)
  for sid in IDS:
   for p in pools[end]:
    x,y=a[sid][p],b[sid][p];checks+=1;ok=(x is None)==(y is None)
    if x is not None and y is not None:ok=ok and abs(float(x)-float(y))<=1e-12+1e-10*abs(float(y))
    if not ok:issues.append({'scenario':mode,'source_id':sid,'end':end,'native':p,'actual':str(x),'oracle':str(y)})
 scenarios.append(mode)
assert time_rank([Fraction(1),Fraction(2),Fraction(2)])==Fraction(5,6)
assert corr_order([Fraction(0),Fraction(1)],[Fraction(3),Fraction(5)])==1
assert corr_order([Fraction(0),Fraction(1)],[Fraction(5),Fraction(3)])==-1
assert corr_order([Fraction(1),Fraction(1)],[Fraction(5),Fraction(3)])is None
units={(p,t):True for p in range(2)for t in range(25)};pools=[[0,1]for _ in range(25)];data={(p,t):(2.,4.,1.,3.,float((p+1)*(t+1)))for p in range(2)for t in range(25)}
p=Production(data,pools,units);assert p.argmax(0,24)==1
assert p.ratio002(0,24)==p.ratio002(1,24)==Fraction(25,23)
r=p.r('ratio002',24,lambda q:p.ratio002(q,24));assert r[0]==r[1]==Fraction(3,4)
scaled=p.scale_rank('ones',24,lambda q:Fraction(1));assert sum(abs(x)for x in scaled.values())==1
assert p.value('004',0,24)==-Fraction(5,9) # all same cross-sectional rank, nine-way time tie
assert p.value('015',0,24)is None # constant high cross-sectional rank across time
r={'status':'PASS_ARTIFICIAL_ONLY'if not issues else'ISSUES','comparisons':checks,'scenarios':scenarios,'issues':issues,'literal_boundary_assertions':10,'real_quote_reads':0}
(H/'test_result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False));assert not issues
