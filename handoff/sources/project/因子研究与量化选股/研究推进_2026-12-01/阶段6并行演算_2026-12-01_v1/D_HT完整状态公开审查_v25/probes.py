"""Public artificial audit. Never opens pricepackets or realresults."""
import sys,json,hashlib,math,random
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;B=json.loads((P/'input_bindings.json').read_text());Q=Path(B['PUBLIC_CODE_READY']['path']).parent/'public_review'
def pin(f):f=Path(f);return dict(path=str(f),bytes=f.stat().st_size,sha256=hashlib.sha256(f.read_bytes()).hexdigest())
for x in B['public_files']+B['source_C']:assert pin(x['path'])==x
sys.path.insert(0,str(Q));from arithmetic import I,S,pi_interval,atan_interval,trig_weight
import full_state as t
from phase_domain import certify,phi
from domain_reference import cyclotomic
checks=[];issues=[]
def check(name,condition,detail=None):assert condition,(name,detail);checks.append({'case':name,'pass':True,'detail':detail})
def contains(a,v):l,h=a.fractions();return l<=v<=h
rng=random.Random(25017);operations=0;division_held=0
for n in range(300):
 a=F(math.ldexp(rng.uniform(-1,1),rng.randint(-700,700)));b=F(math.ldexp(rng.uniform(-1,1),rng.randint(-700,700)));aa,bb=I.point(a),I.point(b)
 assert contains(aa,a)and contains(bb,b)
 for out,v in [(aa+bb,a+b),(aa-bb,a-b),(aa*bb,a*b)]:assert contains(out,v);operations+=1
 if bb.lo<=0<=bb.hi:
  try:aa/bb
  except ValueError:division_held+=1
  else:raise AssertionError('uncertaindenominatoraccepted')
 elif b:assert contains(aa/bb,a/b);operations+=1
check('independent_Fraction_outward_arithmetic_300binary64pairs',True,{'operations':operations,'division_signheld':division_held})
for n in range(2,51):
 production=phi(n);reference=cyclotomic(n);assert {i:F(v)for i,v in enumerate(production)if v}==reference
 assert certify([F(7)]*n,n)['zero_exact']and not certify([F(1)]+[F(0)]*(n-1),n)['zero_exact']
check('cyclotomic2to50_independentconstruction_andknownroots',True)
for n,expected in [(2,[1,1]),(3,[1,1,1]),(4,[1,0,1]),(6,[1,-1,1]),(8,[1,0,0,0,1]),(12,[1,0,-1,0,1])]:check('closedPhi'+str(n),list(phi(n))==expected)
for a,b in [(0.2,0.8),(.33,.67)]:check('binary64literal_pair_notunity_'+str(a),sum([I.point(a),I.point(b)],I.point(0)).fractions()[0]==F(a)+F(b)!=1)
for v in [F(0),F(1),F(-1)]:
 out=atan_interval(I.point(v));target=I.point(0)if v==0 else pi_interval()/I.point(4)if v==1 else-pi_interval()/I.point(4)
 check('analytic_atan_'+str(v),not(out.hi<target.lo or out.lo>target.hi))
check('inclusive_cross_currentpositive_previousequal',t.bounds_bool_less(I.point(0),I.point(1))=={True}and t.bounds_bool_less(I.point(0),I.point(0),True)=={True})
check('strict_increment_at_exactlower_false',t.bounds_bool_less(I.point(1),I.point(1))=={False})
# Certification vs reference-scaled tolerance boundary; noactualtrajectory claim.
center=F(1);tol=F(1,10**12)+F(1,10**10);radius=(tol*S).__floor__();interval=I(S-radius,S+radius);record=t.numeric(interval);lo,hi=interval.fractions();error=abs(F(record['raw'])-lo);reference_tol=F(1,10**12)+F(1,10**10)*abs(lo)
issues.append({'id':'D25-NUMERIC-TOL-BASIS-001','actual_status':record['status'],'raw':record['raw'],'interval':interval.record(),'error':str(error),'tolerance_at_reference_lower_endpoint':str(reference_tol),'exceeds_reference_scaled_tolerance':error>reference_tol,'ratio_over_tolerance':str(error/reference_tol),'scope':'numeric helper certificateboundary; notdemonstratedreachableinrealtrajectory; fixedprofilemustclarifyabs(mid)vsabs(truevalue)'})
# Finitepositivebinary64input, exact intermediate cos coefficients exceedfloatrange.
try:t.projection([I.point(1e308)]*6,6)
except Exception as e:issues.append({'id':'D25-DOMAIN-FLOAT-RANGE-002','input':'6×positivefinitefloat1e308','actual_exception':type(e).__name__,'message':str(e),'scope':'publicexactrealDFTdomainhelper; ordinarypriceimpactnotdemonstrated'})
else:raise AssertionError('largevaluecandidateunexpectedlynotreproduced')
# Exact sourcefirst-three MAMA seeds/4tapWMA independently rationalclosedform.
x=list(map(float,range(1,38)));state=t.compute(x,'MAMA');M=FM=F(0)
for trace in state['states'][:3]:
 i=trace['ordinal'];sm=sum((F(j+1)*F(v)for j,v in enumerate(x[i-3:i+1])),F(0))*F(.1);M=F(1,2)*F(x[i])+F(1,2)*M;FM=F(1,4)*M+F(3,4)*FM
 for key,want in [('smoothed',sm),('MAMA',M),('FAMA',FM)]:
  rec=trace[key];assert F(int(rec['lo']),1<<rec['scale_power2'])<=want<=F(int(rec['hi']),1<<rec['scale_power2'])
check('source_MAMA_seed12_13_14_WMA_FAMA_exactclosedforms',True)
# Exact phasewrap boundary at315; intervaluncertainty mustnot emit wrongsinglebranch.
w={j:I.point(0)for j in range(8)};w[7]=I.point(-1);w[3]=I.point(1)
phase,sine,lead,info=t.phase_step(w,7,8,I.point(8),I.point(0));check('phase_exact315_in_enclosure',contains(phase,F(315)),info['wrap'])
for x in B['public_files']+B['source_C']:assert pin(x['path'])==x
(P/'probe_results.json').write_text(json.dumps({'status':'ISSUES_WITH_BOUNDED_PUBLIC_CHECKS','checks':checks,'issues':issues,'realprice_results_trace_reads':0,'A_source_bytes_unchanged':True},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'checks':len(checks),'issues':[(x['id'],x.get('actual_exception'),x.get('exceeds_reference_scaled_tolerance'))for x in issues]},ensure_ascii=False))
