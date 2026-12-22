"""Independent source-ratio arithmetic and O(N²) integer cross-product ranking.
No production helper/Fraction used in sorting oracle.
"""
from decimal import Decimal,localcontext
import math

def ratio(row):
 o=row['open'];c=row['close']
 if not row['input_ready']or type(o)not in(int,float)or type(c)not in(int,float)or not math.isfinite(o)or not math.isfinite(c)or o<=0 or c<=0:return None
 on,od=float(o).as_integer_ratio();cn,cd=float(c).as_integer_ratio();num=on*cd-cn*od;den=od*cn
 try:
  with localcontext()as ctx:ctx.prec=80;display=float(Decimal(num)/Decimal(den))
 except OverflowError:return None
 if not math.isfinite(display):return None
 return num,den

def verify(rows,outputs):
 observed={x['security_id']:x for x in outputs};refs={x['security_id']:ratio(x)for x in rows};N=sum(x is not None for x in refs.values());assert len(observed)==len(refs);comparisons=0;maxdiff=0.;issues=[]
 for sid,r in refs.items():
  actual=observed[sid];assert actual['full_denominator']==len(refs)and actual['valid_denominator']==N
  if r is None:
   if actual['raw_rank']is not None or actual['raw_component']is not None:issues.append({'security_id':sid,'reason':'MASK_MISMATCH'})
   continue
  n,d=r;less=0;equal=0
  for other in refs.values():
   if other is None:continue
   a,b=other;lhs=a*d;rhs=n*b;less+=int(lhs<rhs);equal+=int(lhs==rhs);comparisons+=1
  expected=(2*less+equal+1)/(2*N)
  with localcontext()as ctx:ctx.prec=80;expected_component=Decimal(n)/Decimal(d);diff=abs(Decimal.from_float(actual['raw_component'])-expected_component);limit=Decimal('1e-12')+Decimal('1e-12')*abs(expected_component)
  maxdiff=max(maxdiff,float(diff))
  cross_match=int(actual['component_numerator'])*d==n*int(actual['component_denominator'])
  if actual['raw_rank']!=expected or diff>limit or not cross_match:issues.append({'security_id':sid,'rank':actual['raw_rank'],'expected_rank':expected,'component_diff':str(diff),'component_exact_crossmatch':cross_match})
 return {'status':'PASS_INDEPENDENT_PAIRWISE_INTEGER_AND_DECIMAL80'if not issues else'ISSUES','full_denominator':len(refs),'valid_denominator':N,'pairwise_comparisons':comparisons,'max_component_Decimal80_diff':maxdiff,'issues':issues,'rank_comparison':'exact float equality of independent rational ordinal / N_valid'}
