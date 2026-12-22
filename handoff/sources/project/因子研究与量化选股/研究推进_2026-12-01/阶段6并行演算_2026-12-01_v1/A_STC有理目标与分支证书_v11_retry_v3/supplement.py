"""Artificial-only additional certificate boundary coverage; no real cache read."""
from pathlib import Path
import importlib.util,sys,json,time
from fractions import Fraction as F
from decimal import Decimal
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;B=H.parent/'A_STC有理目标与分支证书_v11'
def load(n,p):s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
k=load('supp_stc_kernel',B/'kernel.py');o=load('supp_stc_oracle',B/'oracle.py');out=[]
# The same high-offset path shape used by the public diagnosis, now full150 bars.
x=[1e15+float((i%17)*2)+i*.25 for i in range(150)];t=time.monotonic();z=k.certified(x);assert z['state']=='CERTIFIED';b,v=o.reference(x,precision=120);assert b==67 and len(v)==83
for box,a in zip(z['outputs'],v):
 l,u=box.fractions();assert l-F(1,10**100)<=F(a)<=u+F(1,10**100)
out.append({'test':'FULL150_HIGH_OFFSET','state':z['state'],'outputs':83,'Decimal120_inside_exact_enclosure':True,'seconds':time.monotonic()-t})
# Full756 exact Fraction affine certificate is trivial because the MACD is constant.
x=[float(i+1)for i in range(756)];t=time.monotonic();b,y=k.exact_baseline(x,seconds=15);z=k.certified(x);assert b==67 and len(y)==689 and set(y)=={F(0)}and set(z['macd'])=={F(27,2)}
assert all(q.lo==q.hi==0 for q in z['outputs']);out.append({'test':'FULL756_EXACT_FRACTION_RAMP','outputs':689,'MACD':'27/2','all_project_outputs_exact_zero':True,'seconds':time.monotonic()-t})
# Coarse arithmetic must refuse an ambiguous range, not invent a zero-range branch.
for bits in [1,2,4,8]:
 z=k.certified([10.+(i%2)*2 for i in range(150)],bits=bits)
 if z['state']=='RANGE_BRANCH_UNCERTIFIED':
  out.append({'test':'AMBIGUOUS_RANGE_FAILS_CLOSED','bits':bits,'state':z['state'],'failed_ordinal':z['failed_output_ordinal'],'unresolved_range':z['unresolved_range']});break
else:raise AssertionError('No ambiguous interval boundary exercised')
# Piecewise constant path reaches a nonzero hold; no reset-to0 is allowed.
z=k.certified([2. if i<60 else 200. for i in range(180)])
holds=[r for r in z['certificates']if r['branch']=='EXACT_ZERO_RANGE_HOLD'];assert holds and all(int(r['held_fraction']['lo'])==100*(1<<256)==int(r['held_fraction']['hi'])for r in holds)
out.append({'test':'NONZERO_FRACTION_HOLD','state':z['state'],'exact_zero_range_holds_at100':len(holds)})
(H/'supplement_result.json').write_text(json.dumps({'tests':out,'source_reads':0,'real_cache_reads':0},ensure_ascii=False,indent=2)+'\n');print(json.dumps(out,ensure_ascii=False),flush=True)
