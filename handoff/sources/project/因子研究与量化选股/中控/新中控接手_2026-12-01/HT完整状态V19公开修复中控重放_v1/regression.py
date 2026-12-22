"""Public/artificial only. Does not open old real prices, results, or traces."""
from pathlib import Path
import json,math,random,hashlib,subprocess,sys
from fractions import Fraction as F
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;B=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_HT证书与有理域修复_v19');sys.path.insert(0,str(B))
import full_state as new
from frozen_dependencies import I,S
from phase_domain_v19 import certify
b=json.loads((B/'input_bindings.json').read_text());old=Path(b['v17_public'][0]['path']).parent
for ref in b['v17_public']+b['D_public_evidence']:
 raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256']
checks=[]
def check(n,ok,detail=None):
 checks.append(dict(case=n,pass_=bool(ok),detail=detail));assert ok,n
A,R=F(1,10**12),F(1,10**10)
# D25 original boundary interval unchanged.
radius=((A+R)*S).__floor__();interval=I(S-radius,S+radius);z=new.numeric(interval)
check('D25_original_boundary_rejected',z['status']=='ERROR_BOUND_EXCEEDS_FIXED_TOL'and z['raw']is None)
lo,hi=interval.fractions();check('D25_counterexample_exact_endpoint_excess',abs(F(1)-lo)>A+R*abs(lo))
# Just inside the exact endpoint-relative envelope remains accepted.
radius=(((A+R)/(1+R))*S).__floor__();z=new.numeric(I(S-radius,S+radius));check('just_inside_endpoint_relative_bound_accepted',z['status']=='CERTIFIED')
# Independent necessary/sufficient check at endpoints plus random interior rationals.
rng=random.Random(19025);accepted=rejected=0
for j in range(600):
 center=F.from_float(math.ldexp(rng.uniform(-2,2),rng.randint(-20,20)));scale=(A+R*abs(center))*F(rng.randint(1,200),100);iv=I.point(center);rad=int(scale*S);iv=I(iv.lo-rad,iv.hi+rad);out=new.numeric(iv)
 l,u=iv.fractions();v=F(out['midpoint_diagnostic']);expected=max(abs(v-l)-R*abs(l),abs(v-u)-R*abs(u))<=A
 check('endpoint_relative_necessary_sufficient_'+str(j),(out['status']=='CERTIFIED')==expected)
 if expected:
  accepted+=1
  for n in range(11):
   x=l+(u-l)*F(n,10);check('interior_bound_'+str(j)+'_'+str(n),abs(v-x)<=A+R*abs(x))
 else:rejected+=1
# Exact huge rationals must not go through float finiteness.
for N in [2,3,6,8,12,50]:
 for value in [10**400,F(10**400,3),F(-10**400,7)]:
  z=certify([value]*N,N);check('huge_exact_rational_zero_'+str(N)+'_'+str(value.denominator if isinstance(value,F)else 1),z['zero_exact'])
for bad in [None,True,float('nan'),float('inf'),float('-inf'),'1']:
 z=certify([bad,1],2);check('invalid_type_or_nonfinite_'+repr(bad),z['status']=='UNKNOWN_NONFINITE_WINDOW')
z=new.projection([I.point(1e308)]*6,6);check('D25_large_finite_projection_no_overflow',z[2]and z[3])
# Full positive finite input reproducer, not only direct helper.
z=new.compute([1e308]*66,'HT');check('D25_full66_positive_finite_no_overflow',len(z['states'])==29 and len(z['outputs'])==3)
# Two unchanged arithmetic/seed fixtures; source limits preserved.
m=new.compute(list(map(float,range(1,80))),'MAMA');check('MAMA_lookback_seed_unchanged',m['start']==12 and m['lookback']==32 and m['outputs'][0]['ordinal']==32)
h=new.compute([0.]*70,'HT');check('HT_zero_projection_remains_undefined',all(x['HT_DCPHASE'][0]['raw']is None for x in h['outputs']))
# Original full compute must fail on the same D input. Separate process/module space.
code="import sys,json;sys.dont_write_bytecode=True;sys.path.insert(0,sys.argv[1]);import full_state as t\ntry:t.compute([1e308]*66,'HT')\nexcept Exception as e:print(json.dumps({'type':type(e).__name__,'message':str(e)}))\nelse:raise AssertionError('original failure not reproduced')"
p=subprocess.run([sys.executable,'-c',code,str(old)],capture_output=True,text=True);assert p.returncode==0;original=json.loads(p.stdout);check('original_v17_full_failure_preserved',original['type']=='OverflowError',original)
# The patch does not edit any old public source or D evidence.
for ref in b['v17_public']+b['D_public_evidence']:
 raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256']
result=dict(status='PASS_PUBLIC_ARTIFICIAL_PATCH_ONLY',checks=len(checks),failures=sum(not x['pass_']for x in checks),accepted_random_intervals=accepted,rejected_random_intervals=rejected,original_D25_failure=original,checks_detail=checks,real_payload_reads=0,old_real_result_or_trace_reads=0,old_native_differences_522_untouched=True)
(H/'regression_results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='checks_detail'},ensure_ascii=False))
