"""Pure artificial bounds and state invariants; no real packet replay."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import random,json
from fractions import Fraction as F
from decimal import Decimal as D,localcontext
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H/'public_review'))
from arithmetic import I,S
from full_state import period_update
from reference_full import atan,pi
r=random.Random(170512);checks=0
for _ in range(1500):
 a=F(r.randint(-10000,10000),r.randint(1,1000));b=F(r.choice([-1,1])*r.randint(1,10000),r.randint(1,1000));ai=I.point(a);bi=I.point(b)
 for z,v in [(ai+bi,a+b),(ai-bi,a-b),(ai*bi,a*b),(ai/bi,a/b)]:
  lo,hi=z.fractions();assert lo<=v<=hi;checks+=1
bounds=[]
for old in [0,6,20,50]:
 for re in [-2,-1,0,1,2]:
  for im in [-2,-1,0,1,2]:
   z,label=period_update(I.point(old),I.point(re),I.point(im))
   with localcontext()as ctx:
    ctx.prec=220;candidate=D(old)
    if re and im:candidate=2*pi()/atan(D(im)/re)
    candidate=min(candidate,D(1.5)*old);candidate=max(candidate,D(.67)*old);candidate=max(D(6),min(D(50),candidate));value=D(.2)*candidate+D(.8)*old
   lo,hi=z.fractions();assert lo-F(1,10**190)<=F(value)<=hi+F(1,10**190);bounds.append({'old':old,'Re':re,'Im':im,'branch':label})
# Uncertain relation includes both zero-hold and nonzero-source branches, no guessed sign.
box,label=period_update(I.point(20),I(-S,S),I(-S,S));assert label=='UNCERTIFIED_RELATION_RATE_HULL'
for re in [-1,0,1]:
 for im in [-1,0,1]:
  point,_=period_update(I.point(20),I.point(re),I.point(im));assert box.lo<=point.lo<=point.hi<=box.hi
witness=[]
for name in ['alternating','gapless_jump']:
 d=json.loads((H/'artificial'/f'{name}_HT.json').read_text());states={x['ordinal']:x for x in d['full_state']['states']}
 for row in d['full_state']['outputs']:
  if row['HT_DCPHASE'][0]['raw']is None and row['HT_TRENDMODE'][0]['raw']==1:
   s=states[row['ordinal']];assert s['override_possible']==[True];witness.append({'fixture':name,'ordinal':row['ordinal'],'phase_branch':s['phase_branch']['status'],'override_possible':s['override_possible'],'integer_mode':1,'full_project_state_not_native_intermediate':True})
assert witness
flat=json.loads((H/'artificial/flat_MAMA.json').read_text())['full_state']['outputs'][0];assert flat['MAMA'][0]['raw']!=7.0
(H/'invariant_probe_results.json').write_text(json.dumps({'exact_interval_primitive_checks':checks,'period_point_source_branch_checks':len(bounds),'uncertain_relation_point_inclusion_checks':9,'undefined_phase_but_mode1_witnesses':witness,'constant_input_first_MAMA_retains_zero_seed':flat,'no_real_packet_or_source_reads':True},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'exact_primitives':checks,'period_checks':len(bounds),'override_witnesses':len(witness),'flat_first_MAMA':flat['MAMA'][0]['raw']}),flush=True)
