"""Deterministic artificial nonzero witness discovery, not performance selection.

Native flags locate candidate bars; only exact-rational predicate + fresh native
window agreement freezes a witness. Expected values are independently evaluated
mathematical predicates, not assumed from the search flag. Record this limit.
"""
from pathlib import Path
import json,math,numpy as np
from native import C,call
from predicate_oracle import answer
H=Path(__file__).resolve().parent
rng=np.random.default_rng(20261201);size=150000;prev=100.;cols={f:[]for f in ['open','high','low','close']}
for i in range(size):
 anchor=100.+10*math.sin(i*.013);op=prev+float(rng.choice([0.,0.,-.5,.5,-2.,2.,-5.,5.]));op=.85*op+.15*anchor;body=float(rng.choice([0.,.05,-.05,.25,-.25,.5,-.5,1.,-1.,2.,-2.,4.,-4.]));cl=op+body;up=float(rng.choice([0.,0.,.05,.1,.25,.5,1.,2.,4.]));lo=float(rng.choice([0.,0.,.05,.1,.25,.5,1.,2.,4.]));hi=max(op,cl)+up;low=min(op,cl)-lo
 for f,v in zip(['open','high','low','close'],[op,hi,low,cl]):cols[f].append(v)
 prev=cl
fixtures={};summary={}
for sid,c in C.items():
 b,flags=call(sid,cols);found=[];seen=set();failures=[]
 for offset,v in enumerate(flags):
  if v==0:continue
  i=offset+b;window={f:values[i-c['lookback']:i+1]for f,values in cols.items()};exact=answer(sid,window);_,fresh=call(sid,window)
  if exact!=fresh[-1]:failures.append({'index':i,'rational':exact,'freshnative':fresh[-1]});continue
  if exact==0:continue
  if exact not in seen or len(found)<2:
   found.append({'case':'native_guided_artificial_nonzero_witness','synthetic_seed':20261201,'synthetic_position':i,'columns':window,'expected_exact_rational':exact,'native_at_search':v,'fresh_native':fresh[-1],'not_independent_author_definition':True});seen.add(exact)
  if len(found)>=2 and len(seen)>=2:break
  if len(found)>=3:break
 fixtures[sid]=found;summary[sid]={'positive_witnesses':len(found),'magnitudes':sorted(seen),'threshold_disagreements':failures[:10]};print(sid,len(found),sorted(seen),flush=True)
(H/'discovered_fixtures.json').write_text(json.dumps(fixtures,ensure_ascii=False,indent=2)+'\n');(H/'discovery_summary.json').write_text(json.dumps({'seed':20261201,'synthetic_rows':size,'source_data_reads':0,'summary':summary,'missing_nonzero':[s for s,f in fixtures.items()if not f],'scope':'native-guided witness discovery, exact mathematical branch independently recomputed; not proof of author intended semantics'},ensure_ascii=False,indent=2)+'\n')
