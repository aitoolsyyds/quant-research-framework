"""Explicit stable same-formula project lanes. Never masquerades as pinned source."""
import math

def compute(name,columns,params):
 y=columns['close'][-int(params['optInTimePeriod']):];n=len(y)
 if name=='sma':return[math.fsum(y)/n]
 anchor=y[0];d=[v-anchor for v in y];dc=math.fsum(d)/n;xb=(n-1)/2;m=math.fsum((i-xb)*(z-dc)for i,z in enumerate(d))/math.fsum((i-xb)**2 for i in range(n));b=anchor+(dc-m*xb)
 if name=='linearreg_slope':return[m]
 if name=='linearreg_angle':return[math.atan(m)*180/math.pi]
 if name=='linearreg_intercept':return[b]
 # Centered prediction avoids subtracting and re-adding a large intercept.
 return[anchor+(dc+m*((n if name=='tsf'else n-1)-xb))]

def source_sma_running(x,n):
 # Pinned C add-publish-subtract order, including loss of tiny retained terms.
 total=0.;out=[]
 for x0 in x[:n-1]:total+=x0
 for i in range(n-1,len(x)):
  total+=x[i];temp=total;total-=x[i-n+1];out.append(temp/n)
 return out

def source_recurrence(name,cols,p):
 # Binary64 source-order reference separately from exact Decimal coefficients.
 n=int(p.get('optInTimePeriod',1));c=cols.get('close');v=cols.get('volume');h=cols.get('high');l=cols.get('low');size=len(next(iter(cols.values())))
 if name in ['ema','rma','atr','natr']:
  if name in ['atr','natr']:series=[max(h[i]-l[i],abs(c[i-1]-h[i]),abs(c[i-1]-l[i]))for i in range(1,size)]
  else:series=c
  total=0.
  for x in series[:n]:total+=x
  state=total/n;beta=(n-1)/(n+1 if name=='ema'else n);alpha=1.-beta
  if name=='ema'and beta<.5:beta=1.-alpha
  out=[state if name!='natr'or n==1 else state/c[n]*100 if c[n]!=0 else 0.]
  for idx,x in enumerate(series[n:],n):
   state=alpha*x+beta*state
   out.append(state if name!='natr'or n==1 else state/c[idx+1]*100 if c[idx+1]!=0 else 0.)
  return out
 if name=='obv':
  z=v[0];out=[];prev=c[0]
  for cl,vol in zip(c,v):z+=vol if cl>prev else -vol if cl<prev else 0.;out.append(z);prev=cl
  return out
 if name in ['nvi','pvi','pvt','wad','ad','vwap']:
  z=1000. if name in ['nvi','pvi']else 0.;out=[];prev=c[0];pv=v[0]if v is not None else None;sumv=0.
  for i in range(size):
   if name in ['nvi','pvi']:
    cond=v[i]<pv if name=='nvi'else v[i]>pv
    if cond and prev!=0:
     candidate=z;candidate+=((c[i]-prev)/prev)*candidate
     if math.isfinite(candidate):z=candidate
    pv=v[i]
   elif name=='pvt':z+=((c[i]-prev)/prev)*v[i]if prev!=0 else 0.
   elif name=='wad':z+=c[i]-min(l[i],prev)if c[i]>prev else c[i]-max(h[i],prev)if c[i]<prev else 0.
   elif name=='ad':
    if h[i]>l[i]:z+=(((c[i]-l[i])-(h[i]-c[i]))/(h[i]-l[i]))*v[i]
   else:
    typ=(h[i]+l[i]+c[i])/3.;temp=typ*v[i]
    if math.isfinite(typ)and math.isfinite(v[i]):z+=temp;sumv+=v[i]
   out.append(z/sumv if name=='vwap'and sumv>0 else 0. if name=='vwap'else z);prev=c[i]
  return out
 raise ValueError(name)
