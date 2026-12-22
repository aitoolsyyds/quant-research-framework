from pathlib import Path
import json,sys,math,random,importlib.util,hashlib
from fractions import Fraction as F
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;B=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_STC证书边界修复_v22');sys.path.insert(0,str(B));from interval_export import certify_interval,ATOL,RTOL
from stc_export import endpoint
bind=json.loads((B/'input_bindings.json').read_text())
for ref in bind.values():
 b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes']and hashlib.sha256(b).hexdigest()==ref['sha256']
# Compare with already-verified v19 certificate at identical exact dyadic endpoints.
q=Path(bind['v19_verified_numeric']['path']);sys.path.insert(0,str(q.parent));sp=importlib.util.spec_from_file_location('_a22_v19_numeric',q);v19=importlib.util.module_from_spec(sp);sp.loader.exec_module(v19)
sp=importlib.util.spec_from_file_location('_a22_original_stc_export',bind['old_STC_helper']['path']);old=importlib.util.module_from_spec(sp);sp.loader.exec_module(old)
S=1<<256;checks=[]
def check(n,b):checks.append(dict(name=n,pass_=bool(b)));assert b,n
class Box:
 bits=256
 def __init__(self,l,u):self.l,self.u=l,u
 def fractions(self):return self.l,self.u
 def record(self):return dict(lo=str(self.l),hi=str(self.u),bits=256,artificial=True)
def z(box):return dict(state='CERTIFIED',outputs=[box],first_branches=[],certificates=[])
rad=((ATOL+RTOL)*S).__floor__();box=Box(F(S-rad,S),F(S+rad,S));ov,os,_=old.endpoint(z(box));nv,ns,_=endpoint(z(box));check('v21_original_counterexample_preserved',os=='CERTIFIED_RATIONAL_TARGET'and abs(F(ov)-box.l)>ATOL+RTOL*abs(box.l));check('new_rejects_same_counterexample',nv is None and ns=='HOLD_ENCLOSURE_FLOAT_EXPORT_BOUND')
rng=random.Random(22019);accepted=rejected=0
for i in range(500):
 mid=F.from_float(math.ldexp(rng.uniform(-2,2),rng.randint(-20,20)));r=((ATOL+RTOL*abs(mid))*F(rng.randint(1,200),100)*S).__floor__();center=(mid*S).__floor__();l,u=F(center-r,S),F(center+r,S)
 out=certify_interval(l,u);I=v19.I((l*(1<<512)).numerator//(l*(1<<512)).denominator,(u*(1<<512)).numerator//(u*(1<<512)).denominator);answer=v19.numeric(I)
 check('v19_same_exact_endpoints_'+str(i),out['status']==answer['status']and out['raw']==answer['raw'])
 # Independent exhaustive piecewise-linear extrema include endpoints, zero andv.
 v=F(out['midpoint_diagnostic']);points=[l,u]+([F(0)]if l<=0<=u else[])+([v]if l<=v<=u else[])
 expected=max(abs(v-x)-RTOL*abs(x)for x in points)<=ATOL
 check('piecewise_breakpoint_oracle_'+str(i),(out['status']=='CERTIFIED')==expected)
 if expected:
  accepted+=1
  for j in range(9):
   x=l+(u-l)*F(j,8);check('interior_'+str(i)+'_'+str(j),abs(v-x)<=ATOL+RTOL*abs(x))
 else:rejected+=1
for x in [F(-100),F(-1),F(0),F(1),F(100)]:check('exactpoint_'+str(x),endpoint(z(Box(x,x)))[0]==float(x))
check('large_finite_rational_reports_outside_float',certify_interval(F(10**400),F(10**400))['status']=='OUTPUT_OUTSIDE_FLOAT_RANGE')
check('uncertified_kernel_state_kept',endpoint(dict(state='RANGE_BRANCH_UNCERTIFIED',unresolved_range='artificial'))[:2]==(None,'HOLD_UNCERTIFIED_RANGE'))
try:certify_interval(F(2),F(1))
except ValueError:check('invalid_enclosure_rejected',True)
else:raise AssertionError('invalid accepted')
wrong=Box(F(0),F(0));wrong.bits=512
try:endpoint(z(wrong))
except ValueError:check('STC_bits_profile_unchanged',True)
else:raise AssertionError('bitsaccepted')
for ref in bind.values():assert hashlib.sha256(Path(ref['path']).read_bytes()).hexdigest()==ref['sha256']
result=dict(status='PASS_PUBLIC_EXPORT_PATCH_ONLY',checks=len(checks),failures=0,accepted_random=accepted,rejected_random=rejected,details=checks,STC_recurrence_calls=0,real_payload_reads=0,old_real_case_impact='NOT_REVALIDATED_SCOPE_PENDING')
(H/'test_results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='details'},ensure_ascii=False))
