"""Independent Fraction/counting oracle. No imports of production kernels or Qlib."""
from fractions import Fraction
F=lambda x:Fraction.from_float(float(x))
def rank(values,current):
 if current is None:return None
 valid=[x for x in values if x is not None]
 return Fraction(2*sum(v<current for v in valid)+sum(v==current for v in valid)+1,2*len(valid))
def expected(sid,rows,ids,calendar):
 frame={(x['security_id'],x['session_date']):x for x in rows};out={}
 def v(n,d,f):
  x=frame[n,d]
  z=x['values'][f]
  return None if not x['valid'][f]or z is None else F(z)
 for n in ids:
  for i,d in enumerate(calendar):
   x=frame[n,d];values={f:v(n,d,f)for f in x['values']};result=None
   if all(z is not None for z in values.values()):
    if sid=='QLIB::RANK':
     c=values['close'];result=rank([v(n,t,'close')for t in calendar[max(0,i-4):i+1]],c)
    elif sid=='QLIB::KMID':result=(values['close']-values['open'])/values['open']
    elif sid=='FORMULAIC101:012'and i:
     c0=v(n,calendar[i-1],'close');v0=v(n,calendar[i-1],'volume')
     if c0 is not None and v0 is not None:
      delta=values['volume']-v0;sgn=int(delta>0)-int(delta<0);result=-sgn*(values['close']-c0)
    elif sid=='FORMULAIC101:101':result=(values['close']-values['open'])/(values['high']-values['low']+Fraction(1,1000))
    elif sid=='FORMULAIC101:033':result=values['open']/values['close']-1
   out[n,d]=result
 if sid=='FORMULAIC101:033':
  orig=out.copy()
  for n,d in out:out[n,d]=rank([orig[m,d]for m in ids],orig[n,d])
 return out
