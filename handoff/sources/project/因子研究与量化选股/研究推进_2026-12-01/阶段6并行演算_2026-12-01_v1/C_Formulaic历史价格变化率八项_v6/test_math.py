from pathlib import Path
from fractions import Fraction as F
import numpy as np,json,random,math
from kernels import Production,IDS
from oracle import SourceASTOracle
H=Path(__file__).resolve().parent;cfg=json.loads((H/'contract.json').read_text());issues=[];checks=0;scenarios=[]
for mode in ['varying','constant','ties','gap','unit_gap','zero_volume','negative_denominator','changing_pool']:
 rng=random.Random(703);pids=[0,1,2];mats={f:np.full((3,253),np.nan)for f in ['open','high','low','close','volume']};pools=[pids[:]for _ in range(253)]
 if mode=='changing_pool':
  for t in range(247,252):pools[t]=[0,1]if t%2 else[1,2]
 for i in pids:
  for t in range(253):
   c=10+rng.randrange(50)/10;o=c+rng.randrange(-4,5)/10;high=max(o,c)+1;low=min(o,c)-1;v=10+rng.randrange(30)
   if mode=='constant':o,high,low,c,v=10,11,9,10,20
   if mode=='ties':o,high,low,c,v=10,13,9,10+t%3,20+t%2
   if mode=='zero_volume':v=0
   vals=[o,high,low,c,v]
   if mode in ['gap','unit_gap']and t==244:vals=[np.nan]*5
   if mode=='negative_denominator'and t==251:vals[3]=-1
   for f,val in zip(['open','high','low','close','volume'],vals):mats[f][i,t]=val
 # Full-window tests at endpoint; source negative indices remain missing.
 prod=Production(mats,pids,pools);a=prod.compute(252);b=SourceASTOracle(mats,pids,pools).compute(cfg['specs'],252)
 for sid in IDS:
  for p in pids:
   x,y=a[sid][p],b[sid][p];checks+=1;ok=(x is None)==(y is None)
   if x is not None and y is not None:ok=ok and abs(float(x)-float(y))<=1e-12+1e-10*abs(float(y))
   if not ok:issues.append({'mode':mode,'sid':sid,'native':p,'actual':str(x),'oracle':str(y)})
 scenarios.append(mode)
# Direct public fixtures for return input and active/inactive conditional branches.
mats={f:np.full((1,253),np.nan)for f in ['open','high','low','close','volume']};pools=[[0]for _ in range(253)]
for t,c in enumerate([10.,15.,0.,-1.,20.]):mats['close'][0,t]=c
p=Production(mats,[0],pools);assert p.get(0,1,'returns')==F(1,2)
assert p.get(0,0,'returns')is None and p.get(0,2,'returns')is None and p.get(0,3,'returns')is None and p.get(0,4,'returns')is None
mats['close'][0,:]=np.nan;mats['close'][0,-6:]=np.arange(1.,7.);p=Production(mats,[0],pools);assert p.value('001',0,252)==F(1,2) # five positive r branches need C only
mats['close'][0,251]=np.nan;p=Production(mats,[0],pools);assert p.value('001',0,252)is None # missingcondition does not become false
r={'status':'PASS_ARTIFICIAL_ONLY'if not issues else'ISSUES','literal_AST_comparisons':checks,'scenarios':scenarios,'direct_return_conditional_assertions':4,'issues':issues,'actual_source_body_reads':0,'return_profile':cfg['operator_profile']['return_version']}
(H/'test_result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False));assert not issues
