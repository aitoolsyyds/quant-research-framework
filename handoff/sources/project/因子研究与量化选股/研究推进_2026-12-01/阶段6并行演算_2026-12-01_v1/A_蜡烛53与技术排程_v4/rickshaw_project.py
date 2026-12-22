"""Explicit exact project version, same source predicates, binary64 operand profile.

Written as five closed predicates, independent of AST program/evaluator.
"""
from fractions import Fraction
from decimal import Decimal,localcontext
import math
VERSION='RICKSHAWMAN_EXACT_BINARY64_OPERANDS_PREDICATE_v1'
PROFILE='BINARY64_OPERANDS_EXACT_RATIONAL_V1'
FACTORS={'BodyDoji':Fraction.from_float(.1),'ShadowLong':Fraction.from_float(1.),'Near':Fraction.from_float(.2)}
def evaluate(columns,decimal=False):
 assert len({len(columns[f])for f in ['open','high','low','close']})==1 and len(columns['open'])==11
 assert all(math.isfinite(float(v))for f in columns for v in columns[f])
 if decimal:
  with localcontext()as ctx:
   ctx.prec=200;arr={f:list(map(Decimal.from_float,columns[f]))for f in ['open','high','low','close']};factors={k:Decimal.from_float(float(v))for k,v in FACTORS.items()};return _predicates(arr,factors)
 arr={f:list(map(Fraction.from_float,columns[f]))for f in ['open','high','low','close']};return _predicates(arr,FACTORS)
def _predicates(a,factors):
 o,h,l,c=(a[f]for f in ['open','high','low','close']);body=abs(c[-1]-o[-1]);range10=sum(h[i]-l[i]for i in range(10))/10;range5=sum(h[i]-l[i]for i in range(5,10))/5;doji=factors['BodyDoji']*range10;long=factors['ShadowLong']*body;near=factors['Near']*range5;mid=l[-1]+(h[-1]-l[-1])/2
 margins=[doji-body,min(c[-1],o[-1])-l[-1]-long,h[-1]-max(c[-1],o[-1])-long,mid+near-min(o[-1],c[-1]),max(o[-1],c[-1])-(mid-near)];truth=[margins[0]>=0,margins[1]>0,margins[2]>0,margins[3]>=0,margins[4]>=0]
 return{'raw':100 if all(truth)else 0,'predicates':truth,'margins':[str(x)for x in margins],'profile':PROFILE,'project_version':VERSION}
