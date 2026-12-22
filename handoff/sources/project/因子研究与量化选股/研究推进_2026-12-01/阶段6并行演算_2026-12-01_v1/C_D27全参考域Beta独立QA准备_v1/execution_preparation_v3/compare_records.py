"""Pure comparison, never source reader or answer generator; no production imports."""
from decimal import Decimal,localcontext
from fractions import Fraction
from collections import Counter
import json,math
TAIL_KEYS=['status','population_rows','population_classes','valid_rows','held_rows','reason_counts','reference_assumed_at','latest_valid_assumed_at','actual_available_at','actual_published_at']
BETA_KEYS=['status','source_id','definition_version','month','decision_at','window_observed_rows','pairs','window_details','latest_required_assumed_at','actual_available_at','actual_published_at']
def multiset(x):return Counter(json.dumps(v,sort_keys=True,default=str)for v in x)
def compare_tail(expected,actual):
 diff=[]
 for k in TAIL_KEYS:
  if k not in actual or expected[k]!=actual[k]:diff.append((k,expected.get(k),actual.get(k)))
 if multiset(expected['locator_partitions'])!=multiset(actual.get('locator_partitions',[])):diff.append(('locator_partitions',expected['locator_partitions'],actual.get('locator_partitions')))
 if expected['value']is None:
  if actual.get('value')is not None:diff.append(('value',None,actual.get('value')))
 else:
  for k in ['cutoff','n']:
   if expected[k]!=actual.get(k):diff.append((k,expected[k],actual.get(k)))
  if actual.get('value')is None:diff.append(('value',str(expected['value']),None))
  else:
   with localcontext()as c:
    c.prec=180;e=Decimal(str(expected['value']));a=Decimal(str(actual['value']));tol=Decimal('1e-70')*(1+abs(e))
    if not a.is_finite()or abs(a-e)>tol:diff.append(('value',str(e),str(a)))
 return diff

def compare_beta(expected,actual):
 diff=[]
 for k in BETA_KEYS:
  if k not in actual or expected.get(k)!=actual[k]:diff.append((k,expected.get(k),actual.get(k)))
 if expected['value']!=actual.get('value'):diff.append(('value',expected['value'],actual.get('value')))
 if expected.get('exact_beta')is not None:
  try:equal=Fraction(expected['exact_beta'])==Fraction(actual['exact_beta'])
  except (KeyError,ValueError,ZeroDivisionError):equal=False
  if not equal:diff.append(('exact_beta',expected['exact_beta'],actual.get('exact_beta')))
  if expected['intercept']!=actual.get('intercept'):diff.append(('intercept',expected['intercept'],actual.get('intercept')))
 return diff

def compare_target_pool(expected,actual):
 e={r['permaticker']:r for r in expected};a={r['permaticker']:r for r in actual}
 if len(e)!=len(expected)or len(a)!=len(actual)or e.keys()!=a.keys():raise ValueError('EXACT_TARGET_KEYSET_WITH_MULTIPLICITY')
 return {str(k):z for k in sorted(e)if (z:=compare_beta(e[k],a[k]))}
