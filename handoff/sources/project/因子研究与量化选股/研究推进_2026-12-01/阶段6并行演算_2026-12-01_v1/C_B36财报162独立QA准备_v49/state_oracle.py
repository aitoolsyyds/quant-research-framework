"""Branch-local expectations, not a substitute for source carry/merge selectors."""
from fractions import Fraction as F

def cell(value,state):return dict(value=F(value) if value is not None else None,state=state)
def ratio(numerator,denominator):
 cells=[numerator,denominator]
 if any(c['state'] not in ['VALID','SOURCE_MISSING'] for c in cells):return dict(value=None,state='HELD')
 if any(c['state']=='SOURCE_MISSING' for c in cells):return dict(value=None,state='SOURCE_NULL')
 if denominator['value']<0:return dict(value=None,state='HELD') # nativeAT fallback unbound
 if denominator['value']==0:return dict(value=None,state='SOURCE_NULL')
 return dict(value=numerator['value']/denominator['value'],state='FINITE')
def rd_zero(c):
 if c['state']=='SOURCE_MISSING':return cell(0,'VALID')
 return c

def four_flow(cells):
 if len(cells)!=4:return cell(None,'CACHE_GAP')
 if any(c['state'] not in ['VALID','SOURCE_MISSING'] for c in cells):return cell(None,'HELD_UNKNOWN')
 if any(c['state']=='SOURCE_MISSING' for c in cells):return cell(None,'SOURCE_MISSING')
 return cell(sum(c['value'] for c in cells),'VALID')
