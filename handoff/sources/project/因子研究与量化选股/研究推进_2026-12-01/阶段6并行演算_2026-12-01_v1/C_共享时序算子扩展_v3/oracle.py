"""Independent scalar Fraction/Decimal source oracle; no Qlib/pandas or production import."""
from fractions import Fraction
from decimal import Decimal,localcontext
import ast,math
F=lambda x:None if x is None or not math.isfinite(x)else Fraction.from_float(float(x))
def dec(x):return Decimal(x.numerator)/Decimal(x.denominator)
def root(x):
 with localcontext()as c:c.prec=80;return float(dec(x).sqrt())
def rank(v,last):return None if last is None else Fraction(2*sum(x<last for x in v)+sum(x==last for x in v)+1,2*len(v))
def qlib_scalar(variant,values,t):
 c=list(map(F,values));cache={}
 def calc(n,i):
  if i<0:return None
  key=(ast.dump(n),i)
  if key in cache:return cache[key]
  def done(x):cache[key]=x;return x
  if isinstance(n,ast.Constant):return F(n.value)
  if isinstance(n,ast.Name):return c[i]
  if isinstance(n,ast.Expression):return calc(n.body,i)
  if isinstance(n,ast.Compare):
   a,b=calc(n.left,i),calc(n.comparators[0],i)
   return Fraction(0)if a is None or b is None else Fraction(int(a>b if isinstance(n.ops[0],ast.Gt)else a<b))
  if isinstance(n,ast.BinOp):
   a,b=calc(n.left,i),calc(n.right,i)
   if a is None or b is None:return None
   if isinstance(n.op,ast.Add):return a+b
   if isinstance(n.op,ast.Sub):return a-b
   if isinstance(n.op,ast.Mult):return a*b
   if isinstance(n.op,ast.Div):return None if b==0 else a/b
  name=n.func.id;args=n.args
  if name=='Ref':return done(calc(args[0],i-int(args[1].value)))
  if name=='Abs':
   x=calc(args[0],i);return None if x is None else abs(x)
  if name=='Greater':
   a,b=calc(args[0],i),calc(args[1],i);return None if a is None or b is None else max(a,b)
  w=int(args[1].value);pairs=[(j,calc(args[0],j))for j in range(max(0,i-w+1),i+1)];valid=[v for j,v in pairs if v is not None];N=len(valid)
  if not N:return None
  mean=sum(valid)/N
  if name=='Mean':return done(mean)
  if name=='Sum':return done(sum(valid))
  if name=='Std':return done(None if N<2 else F(root(sum((x-mean)**2 for x in valid)/(N-1))))
  if name=='Rank':return done(rank(valid,calc(args[0],i)))
  if name=='Quantile':
   vv=sorted(valid);q=F(args[2].value);pos=(N-1)*q;k=pos.numerator//pos.denominator;frac=pos-k;return done(vv[k] if k==N-1 else vv[k]*(1-frac)+vv[k+1]*frac)
  pp=[(Fraction(j),v)for j,v in pairs if v is not None]
  if N<2:return None
  xm=sum(x for x,y in pp)/N;ym=mean;xx=sum((x-xm)**2 for x,y in pp);xy=sum((x-xm)*(y-ym)for x,y in pp);yy=sum((y-ym)**2 for x,y in pp)
  if xx==0:return None
  slope=xy/xx
  if name=='Slope':return done(slope)
  if name=='Resi':return done(None if c[i]is None else c[i]-(ym+slope*(i-xm)))
  if name=='Rsquare':
   if yy==0 or (N>1 and root(yy/(N-1))<=2e-5):return None
   return done(xy*xy/(xx*yy))
  raise ValueError(name)
 tree=ast.parse(variant['formula'].replace('$close','C'),mode='eval');r=calc(tree,t);return None if r is None else float(r)

def formulaic_scalar(tree,values,t):
 c=list(map(F,values));memo={}
 def calc(n,i):
  if i<0:return None
  key=(id(n),i)
  if key in memo:return memo[key]
  k=n['kind'];r=None
  if k=='input':r=c[i]
  elif k=='number':r=Fraction(n['literal'])
  elif k=='unary':
   a=calc(n['x'],i);r=None if a is None else -a
  elif k=='conditional':
   cond=calc(n['condition'],i);r=None if cond is None else calc(n['yes']if cond else n['no'],i)
  elif k=='binary':
   a,b=calc(n['left'],i),calc(n['right'],i)
   if a is not None and b is not None:
    op=n['op']
    if op=='+':r=a+b
    elif op=='-':r=a-b
    elif op=='*':r=a*b
    elif op=='/':r=None if b==0 else a/b
    elif op=='<':r=a<b
    elif op=='==':r=a==b
    elif op=='||':r=bool(a or b)
    else:raise ValueError(op)
  elif k=='call':
   name=n['name'];args=n['args'];w=int(Fraction(args[1]['literal']))
   if name=='delay':r=calc(args[0],i-w)
   elif name=='delta':
    a,b=calc(args[0],i),calc(args[0],i-w);r=None if a is None or b is None else a-b
   else:
    v=[calc(args[0],j)for j in range(i-w+1,i+1)]
    if all(x is not None for x in v):
     if name in ('ts_min','min'):r=min(v)
     elif name in ('ts_max','max'):r=max(v)
     elif name=='sum':r=sum(v)
     else:raise ValueError(name)
  memo[key]=r;return r
 r=calc(tree,t);return None if r is None else float(r)
