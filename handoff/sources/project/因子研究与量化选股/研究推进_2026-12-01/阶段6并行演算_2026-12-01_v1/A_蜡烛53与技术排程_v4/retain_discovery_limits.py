from pathlib import Path
import json,math,numpy as np
from native import C,call
from predicate_oracle import answer
H=Path(__file__).resolve().parent;summary=json.loads((H/'discovery_summary.json').read_text());targets={sid:[x['index']for x in d['threshold_disagreements']]for sid,d in summary['summary'].items()if d['threshold_disagreements']};rng=np.random.default_rng(20261201);prev=100.;cols={f:[]for f in ['open','high','low','close']}
for i in range(max(idx for ids in targets.values()for idx in ids)+1):
 anchor=100.+10*math.sin(i*.013);op=prev+float(rng.choice([0.,0.,-.5,.5,-2.,2.,-5.,5.]));op=.85*op+.15*anchor;body=float(rng.choice([0.,.05,-.05,.25,-.25,.5,-.5,1.,-1.,2.,-2.,4.,-4.]));cl=op+body;up=float(rng.choice([0.,0.,.05,.1,.25,.5,1.,2.,4.]));lo=float(rng.choice([0.,0.,.05,.1,.25,.5,1.,2.,4.]));hi=max(op,cl)+up;low=min(op,cl)-lo
 for f,v in zip(['open','high','low','close'],[op,hi,low,cl]):cols[f].append(v)
 prev=cl
out=[]
for sid,indices in targets.items():
 for i in indices:
  w={f:v[i-C[sid]['lookback']:i+1]for f,v in cols.items()};_,ys=call(sid,w);q,tr=answer(sid,w,True,True);binary=answer(sid,w,False);assert ys[-1]!=q;out.append({'source_id':sid,'case':'retained_discovery_math_branch_disagreement','synthetic_seed':20261201,'synthetic_position':i,'columns':w,'native':ys[-1],'fresh_binary64_predicate':binary,'fresh_rational_predicate':q,'trace':tr,'status':'ISSUE_SOURCE_FLOAT_VS_EXACT_MATH_BRANCH_BOUNDARY','scope':'explicit local numeric domain limitation; no candidate silently discarded from evidence, no tolerance for integerpattern','source_conformance_pass':ys[-1]==binary,'author_semantic_equivalence_unverified':True})
(H/'discovery_math_limits.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'retained':len(out),'native_float_predicate_matches':sum(x['source_conformance_pass']for x in out)}))
