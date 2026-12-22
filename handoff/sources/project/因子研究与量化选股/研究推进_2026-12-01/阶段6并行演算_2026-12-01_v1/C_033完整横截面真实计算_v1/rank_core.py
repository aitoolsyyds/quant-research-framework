"""One Formulaic033 exact-ratio CS adapter; not a general formula engine."""
from fractions import Fraction
import math,re
VERSION='PROJECT_FORMULAIC033_average_ties_over_Nvalid_EXACT_RATIO_v1'
def calculate(rows,expected_ids):
 if len(expected_ids)!=len(set(expected_ids))or not expected_ids or len(expected_ids)>21052:raise ValueError('EXACT_POOL_REQUIRED')
 if any(type(x)is not str or re.fullmatch(r'SHARADAR:[1-9][0-9]*',x)is None for x in expected_ids):raise ValueError('ASCII_NATIVE_IDS')
 byid={}
 for r in rows:
  if set(r)!={'security_id','open','close','input_ready','invalid_reason'}:raise ValueError('EXACT_COMPONENT_FIELDS')
  if r['security_id']in byid:raise ValueError('DUPLICATE_POOL_KEY')
  byid[r['security_id']]=r
 if set(byid)!=set(expected_ids):raise ValueError('COMPLETE_EXPECTED_POOL_KEYS_REQUIRED')
 raw={};reasons={}
 for sid in expected_ids:
  row=byid[sid];o=row['open'];c=row['close']
  if type(row['input_ready'])is not bool:raise ValueError('EXPLICIT_VALIDITY')
  if not row['input_ready']:raw[sid]=None;reasons[sid]=row['invalid_reason']or'INPUT_NOT_READY';continue
  if type(o)not in(int,float)or type(c)not in(int,float)or not math.isfinite(o)or not math.isfinite(c)or o<=0 or c<=0:raw[sid]=None;reasons[sid]='INVALID_PRICE_DOMAIN';continue
  q=Fraction.from_float(float(o))/Fraction.from_float(float(c))-1
  try:display=float(q)
  except OverflowError:display=float('inf')
  if not math.isfinite(display):raw[sid]=None;reasons[sid]='NONFINITE_COMPONENT_DISPLAY';continue
  raw[sid]=q;reasons[sid]=None
 valid=sorted((q,sid)for sid,q in raw.items()if q is not None);N=len(valid);ranks={};i=0
 while i<N:
  j=i+1
  while j<N and valid[j][0]==valid[i][0]:j+=1
  value=Fraction(i+1+j,2*N)
  for k in range(i,j):ranks[valid[k][1]]=value
  i=j
 return [{'security_id':sid,'raw_component':None if raw[sid]is None else float(raw[sid]),'component_numerator':None if raw[sid]is None else str(raw[sid].numerator),'component_denominator':None if raw[sid]is None else str(raw[sid].denominator),'raw_rank':None if raw[sid]is None else float(ranks[sid]),'rank_fraction':None if raw[sid]is None else str(ranks[sid]),'value_status':'VALID'if raw[sid]is not None else'INVALID','missing_reason':reasons[sid],'full_denominator':len(expected_ids),'valid_denominator':N,'project_version':VERSION}for sid in expected_ids]
