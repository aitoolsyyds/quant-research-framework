from pathlib import Path
from fractions import Fraction
import importlib.util,sys
p=Path(__file__).resolve().parent.parent/'C_横截面时序组合计算_v2/operators.py'
s=importlib.util.spec_from_file_location('frozen_c7_operators',p);m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m)
IDS=('006','023','026','053','054')
class Production(m.Production):
 def time_rank(self,p,t,field):
  xs=self.window(p,t,field,5)
  if any(x is None for x in xs):return None
  z=xs[-1];return Fraction(2*sum(x<z for x in xs)+sum(x==z for x in xs)+1,10)
 def c026(self,p,t):
  return m.pearson([self.time_rank(p,k,'volume')for k in range(t-4,t+1)],[self.time_rank(p,k,'high')for k in range(t-4,t+1)])
 def imbalance(self,p,t):
  c=self.get(p,t,'close');l=self.get(p,t,'low');h=self.get(p,t,'high')
  return None if c is None or l is None or h is None or c==l else((c-l)-(h-c))/(c-l)
 def value(self,sid,p,t):
  if sid=='006':
   x=m.pearson(self.window(p,t,'open',10),self.window(p,t,'volume',10));return None if x is None else-x
  if sid=='023':
   xs=self.window(p,t,'high',20)
   if any(x is None for x in xs):return None
   return -(xs[-1]-xs[-3])if sum(xs)/20<xs[-1]else Fraction(0)
  if sid=='026':
   qs=[self.c026(p,k)for k in range(t-2,t+1)];return None if any(x is None for x in qs)else-max(qs)
  if sid=='053':
   a=self.imbalance(p,t);b=self.imbalance(p,t-9);return None if a is None or b is None else-(a-b)
  if sid=='054':
   l,c,o,h=[self.get(p,t,f)for f in ['low','close','open','high']]
   if any(x is None for x in [l,c,o,h])or l==h or c==0:return None
   return -((l-c)*o**5)/((l-h)*c**5)
  raise ValueError('EXACT5_ONLY')
 def compute(self,endpoint):return{sid:{p:self.value(sid,p,endpoint)for p in self.pools[endpoint]}for sid in IDS}
