from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
import random,json
import kernels as k
import oracle as o
h=Path(__file__).resolve().parent;rng=random.Random(53);checks=0;issues=[]
for scenario in ['varying','ties','flat','high_offset','large_scale','tiny_scale']:
 ex={};ev={};cp={};ce={}
 for pid in range(12):
  closes=[10+rng.randrange(100)/10 for t in range(201)];opens=[c+rng.randrange(-5,6)/10 for c in closes]
  if scenario=='ties':closes=[10+t%3 for t in range(201)];opens=[x+0.5 for x in closes]
  if scenario=='flat':closes=[10.]*201;opens=[11.]*201
  if scenario=='high_offset':closes=[x+1e12 for x in closes];opens=[x+1e12 for x in opens]
  if scenario=='large_scale':closes=[x*1e40 for x in closes];opens=[x*1e40 for x in opens]
  if scenario=='tiny_scale':closes=[x*1e-40 for x in closes];opens=[x*1e-40 for x in opens]
  ex[pid]=k.component018(opens[-10:],closes[-10:]);ev[pid]=o.scalar018(opens[-10:],closes[-10:]);cp[pid]=k.component037(opens,closes);ce[pid]=o.scalar037(opens,closes);checks+=2
  if cp[pid]!=ce[pid]:issues.append({'037':scenario,'pid':pid})
 rr,bounds,stats=k.rank018(ex);er=o.ranks(ev)
 for p in ex:
  checks+=1
  if rr[p]!=(None if er[p]is None else-er[p]):issues.append({'018rank':scenario,'pid':p})
  if ex[p]is not None:
   with localcontext()as ctx:
    ctx.prec=160;lo,hi=bounds[p];a=Decimal(lo.numerator)/Decimal(lo.denominator);b=Decimal(hi.numerator)/Decimal(hi.denominator)
    # Decimal is approximate; interval proof itself is rational, rank equality above exact.
    assert a-Decimal('1e-130')<=ev[p]<=b+Decimal('1e-130')
assert k.canonical(F(1),[(F(2),F(1)),(F(8),F(-1))])==(F(1),((F(2),F(-1)),))
assert k.canonical(F(0),[(F(4,9),F(3))])==(F(2),())
assert k.rank({1:F(0),2:F(0),3:None})=={1:F(3,4),2:F(3,4),3:None}
# Extremely close distinct values cannot become epsilon ties: proof must reject them.
try:k.rank018({0:k.canonical(F(0),[(F(2),F(1))]),1:k.canonical(F(1,10**100),[(F(2),F(1))])})
except ValueError as e:assert str(e)=='UNPROVEN_DISTINCT_ROOT_ORDER'
else:raise AssertionError('UNPROVEN_ORDER_NOT_BLOCKED')
result={'status':'PASS_ARTIFICIAL_ONLY'if not issues else'ISSUES','component_and_rank_comparisons':checks,'scenarios':6,'direct_boundaries':4,'issues':issues,'actual_source_reads':0}
(h/'test_result.json').write_text(json.dumps(result,indent=2)+'\n');print(result);assert not issues
