"""Exact mathematical threshold evaluation of disclosed source predicates.

Predicates are source-derived, not an independent author-definition proof.
Fresh range averages avoid copying native incremental rolling arithmetic.
"""
from pathlib import Path
from fractions import Fraction
import json,math,operator
H=Path(__file__).resolve().parent;CFG=json.loads((H/'contract.json').read_text());PROGRAMS=json.loads((H/'predicate_programs.json').read_text());SETTINGS=CFG['source_settings']['candle_settings']
OPS={'+':operator.add,'-':operator.sub,'*':operator.mul,'/':operator.truediv,'>':operator.gt,'<':operator.lt,'>=':operator.ge,'<=':operator.le,'==':operator.eq,'!=':operator.ne}
class Oracle:
 def __init__(self,columns,rational=True):
  self.rational=rational;self.Q=Fraction.from_float if rational else float
  self.arr={k:[self.Q(float(v))for v in columns[k]]for k in ['open','high','low','close']};self.env={'inOpen':self.arr['open'],'inHigh':self.arr['high'],'inLow':self.arr['low'],'inClose':self.arr['close']};self.trace=[]
 def candle_range(self,kind,i):
  o,h,l,c=(self.arr[k][i]for k in ['open','high','low','close'])
  if kind==0:return abs(c-o)
  if kind==1:return h-l
  return(h-max(c,o))+(min(c,o)-l)
 def threshold(self,name,i):
  kind,n,f=SETTINGS[name];assert i>=n
  r=sum((self.candle_range(kind,j)for j in range(i-n,i)),0)/n if n else self.candle_range(kind,i);return self.Q(f)*r/(2 if kind==2 else 1)
 def e(self,x):
  op=x[0]
  if op=='id':return self.env[x[1]]
  if op=='literal':return int(x[2],0)if 'int'in x[1]else self.Q(float(x[2]))
  if op=='at':
   a=self.e(x[1]);i=int(self.e(x[2]));assert 0<=i<len(a),(i,len(a));return a[i]
  if op=='fresh_threshold':return self.threshold(x[1],int(self.e(x[2])))
  if op=='&&':return bool(self.e(x[1]))and bool(self.e(x[2]))
  if op=='||':return bool(self.e(x[1]))or bool(self.e(x[2]))
  if op=='!':return not self.e(x[1])
  if op in ['+','-']and len(x)==2:return self.e(x[1])if op=='+'else-self.e(x[1])
  if op in OPS:return OPS[op](self.e(x[1]),self.e(x[2]))
  if op=='choose':return self.e(x[2]if self.e(x[1])else x[3])
  if op=='call':
   f=x[1];a=[self.e(z)for z in x[2]]
   if f in ['min','fmin']:return min(a)
   if f in ['max','fmax']:return max(a)
   if f=='fabs':return abs(a[0])
   if f=='ta_highlowrange':return a[0]-a[1]
   if f=='ta_realbody':return abs(a[0]-a[1])
   if f=='ta_candlecolor':return 1 if a[0]>=a[1]else-1
   if f=='ta_uppershadow':return a[0]-max(a[1:])
   if f=='ta_lowershadow':return min(a[1:])-a[0]
   if f=='ta_realbodygapup':return min(a[:2])>max(a[2:])
   if f=='ta_realbodygapdown':return max(a[:2])<min(a[2:])
   if f=='ta_candlegapup':return a[0]>a[1]
   if f=='ta_candlegapdown':return a[0]<a[1]
   raise ValueError(('helper',f))
  raise ValueError(x)
 def run(self,program):
  if not isinstance(program,list):raise ValueError('nonexecutable sourceprogram; use explicit bounded state oracle')
  for p in program:
   if p[0]=='if':
    yes=bool(self.e(p[1]));self.trace.append({'condition':p[1],'result':yes});self.run(p[2]if yes else p[3])
   elif p[0]=='assign':
    if p[2]=='=':self.env[p[1]]=self.e(p[3])
    else:self.env[p[1]]=OPS[p[2][0]](self.env[p[1]],self.e(p[3]))
   elif p[0]=='output':
    v=self.e(p[2]);self.env['OUTPUT']=v if p[1]=='='else OPS[p[1][0]](self.env.get('OUTPUT',0),v)
   else:raise ValueError(p)
 def state(self,name,start,end):
  h,l,c=(self.arr[k]for k in ['high','low','close']);pending=None;result=0
  for i in range(start-3,end+1):
   if name=='cdlhikkake':
    inside=h[i-1]<h[i-2]and l[i-1]>l[i-2];bull=h[i]<h[i-1]and l[i]<l[i-1];bear=h[i]>h[i-1]and l[i]>l[i-1];detect=inside and(bull or bear)
   else:
    near=self.threshold('Near',i-2);inside=h[i-2]<h[i-3]and l[i-2]>l[i-3]and h[i-1]<h[i-2]and l[i-1]>l[i-2];bull=h[i]<h[i-1]and l[i]<l[i-1]and c[i-2]<=l[i-2]+near;bear=h[i]>h[i-1]and l[i]>l[i-1]and c[i-2]>=h[i-2]-near;detect=inside and(bull or bear)
   signal=0
   if detect:
    direction=1 if bull else-1;pending={'detected':i,'direction':direction,'high':h[i-1],'low':l[i-1]};signal=100*direction
   elif pending is not None and i-pending['detected']<=3:
    if(pending['direction']>0 and c[i]>pending['high'])or(pending['direction']<0 and c[i]<pending['low']):signal=200*pending['direction'];pending=None
   elif pending is not None:pending=None
   if i==end:result=signal
   self.trace.append({'state_bar':i,'signal':signal,'pending_origin':None if pending is None else pending['detected']})
  return result

def answer(sid,columns,rational=True,trace=False,mode='source_window'):
 c=CFG['functions'][sid]
 sizes={len(columns[k])for k in ['open','high','low','close']};assert len(sizes)==1
 size=next(iter(sizes));assert size>=c['container_bars']and all(math.isfinite(float(v))for k in ['open','high','low','close']for v in columns[k])
 if mode=='source_window':assert size==c['container_bars'],'explicit source window length required; longer artificialbatch needs mode=batch_from_lookback'
 elif mode!='batch_from_lookback':raise ValueError('unknown oracle mode')
 o=Oracle(columns,rational);end=len(columns['open'])-1;start=c['lookback']
 if c['kind']=='BOUNDED_CONFIRMATION_STATE':out=o.state(c['name'],start,end)
 else:o.env.update({k:o.Q(v)for k,v in c['parameters'].items()});o.env['i']=end;o.env['OUTPUT']=0;o.run(PROGRAMS[sid]);out=int(o.env['OUTPUT'])
 return(out,o.trace)if trace else out
