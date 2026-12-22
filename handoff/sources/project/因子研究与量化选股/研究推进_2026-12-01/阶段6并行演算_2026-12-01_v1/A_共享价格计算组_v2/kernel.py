"""Stable direct mathematical candidates; never silently call them source arithmetic."""
import math

def compute(name,x,p):
 n=int(p['optInTimePeriod'])
 if name in ['ROCP','ROCR','ROCR100']:
  a,b=x[0],x[-1]
  if a==0:return 0.0
  return (b-a)/a if name=='ROCP'else b/a*(100.0 if name=='ROCR100'else 1.0)
 if name=='MIDPOINT':return(min(x)+max(x))/2
 if name=='MEDIAN':
  s=sorted(x);return s[n//2]if n%2 else(s[n//2-1]+s[n//2])/2
 if name=='PERCENTILE':
  k=min(n,max(1,math.ceil(float(p['optInPercentile'])*n/100.0)));return sorted(x)[k-1]
 if name=='PERCENTRANK':return(sum(a<x[-1]for a in x[:-1])/n)*100.0
 if name=='WMA':return math.fsum((i+1)*v for i,v in enumerate(x))/(n*(n+1)/2)
 if name=='TRIMA':
  weights=[min(i+1,n-i)for i in range(n)];return math.fsum(w*v for w,v in zip(weights,x))/sum(weights)
 shift=x[0]; delta=[v-shift for v in x]; center=math.fsum(delta)/n; mean=shift+center
 if name=='AVGDEV':return math.fsum(abs(v-center)for v in delta)/n
 if name in ['VAR','STDDEV']:
  value=math.fsum((v-center)**2 for v in delta)/n
  return value if name=='VAR'else math.sqrt(value)*float(p['optInNbDev'])
 xb=(n-1)/2;m=math.fsum((i-xb)*(v-center)for i,v in enumerate(delta))/math.fsum((i-xb)**2 for i in range(n));b=mean-m*xb
 return {'LINEARREG':lambda:b+m*(n-1),'LINEARREG_SLOPE':lambda:m,'LINEARREG_INTERCEPT':lambda:b,'LINEARREG_ANGLE':lambda:math.atan(m)*(180/math.pi),'TSF':lambda:b+m*n}[name]()

def required_positions(name,size):return[0,size-1]if name in ['ROCP','ROCR','ROCR100']else list(range(size))
def usable_window(name,rows,score):
 for i in required_positions(name,len(rows)):
  r=rows[i]
  if not r['source_observation_present']:return'MISSING_REQUIRED_WINDOW'
  if r['close']is None or not math.isfinite(r['close']):return'NONFINITE_REQUIRED_WINDOW'
  if r['close']<=0:return'NONPOSITIVE_REQUIRED_PRICE'
  if r['field_issue_mask']is None or int(r['field_issue_mask'])&776:return'PURPOSE_FIELD_MASK_REJECT'
  if r['assumed_available_at']is None or r['assumed_available_at']>score:return'UNAVAILABLE_DEPENDENCY'
 return'VALID'
