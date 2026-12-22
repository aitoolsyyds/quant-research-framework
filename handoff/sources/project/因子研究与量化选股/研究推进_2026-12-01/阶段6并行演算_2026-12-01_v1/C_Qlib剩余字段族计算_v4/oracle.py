"""Independent vector AST math for318 frozen variants. No production/native math import."""
from fractions import Fraction
from decimal import Decimal,localcontext
import ast,re,math

def F(v):return None if v is None or not math.isfinite(v)else Fraction.from_float(float(v))
def dec(q):return Decimal(q.numerator)/Decimal(q.denominator)
def sqrt(q):
 with localcontext()as ctx:ctx.prec=80;return float(dec(q).sqrt())

def evaluate(formula,inputs):
 n=len(next(iter(inputs.values())));tree=ast.parse(re.sub(r'\$([a-z]+)',lambda m:m[1].upper(),formula),mode='eval');names={f.upper():list(map(F,x))for f,x in inputs.items()}
 def ev(node):
  if isinstance(node,ast.Expression):return ev(node.body)
  if isinstance(node,ast.Name):return names[node.id]
  if isinstance(node,ast.Constant):return[F(node.value)]*n
  if isinstance(node,ast.UnaryOp):return[None if x is None else-x for x in ev(node.operand)]
  if isinstance(node,ast.BinOp):
   a,b=ev(node.left),ev(node.right);out=[]
   for x,y in zip(a,b):
    if x is None or y is None:out.append(None)
    elif isinstance(node.op,ast.Add):out.append(x+y)
    elif isinstance(node.op,ast.Sub):out.append(x-y)
    elif isinstance(node.op,ast.Mult):out.append(x*y)
    elif isinstance(node.op,ast.Div):out.append(None if y==0 else x/y)
    else:raise ValueError(type(node.op))
   return out
  name=node.func.id;args=node.args;a=ev(args[0])
  if name=='Ref':w=int(args[1].value);assert w>0;return[None]*min(n,w)+a[:max(0,n-w)]
  if name=='Abs':return[None if x is None else abs(x)for x in a]
  if name=='Log':
   out=[]
   with localcontext()as ctx:
    ctx.prec=80
    for x in a:out.append(None if x is None or x<=0 else F(float(dec(x).ln())))
   return out
  if name in ['Greater','Less']:
   b=ev(args[1]);fn=max if name=='Greater'else min;return[None if x is None or y is None else fn(x,y)for x,y in zip(a,b)]
  if name=='Corr':w=int(args[2].value);b=ev(args[1])
  else:w=int(args[1].value)
  out=[]
  for i in range(n):
   aa=a[max(0,i-w+1):i+1];valid=[x for x in aa if x is not None]
   if not valid:out.append(None);continue
   if name=='Mean':out.append(sum(valid)/len(valid))
   elif name=='Sum':out.append(sum(valid))
   elif name=='Max':out.append(max(valid))
   elif name=='Min':out.append(min(valid))
   elif name in ['IdxMax','IdxMin']:
    if any(x is None for x in aa):out.append(Fraction(aa.index(None)+1))
    else:target=max(aa)if name=='IdxMax'else min(aa);out.append(Fraction(aa.index(target)+1))
   elif name=='Std':
    if len(valid)<2:out.append(None)
    else:mean=sum(valid)/len(valid);out.append(F(sqrt(sum((x-mean)**2 for x in valid)/(len(valid)-1))))
   elif name=='Corr':
    bb=b[max(0,i-w+1):i+1];ys=[y for y in bb if y is not None];pairs=[(x,y)for x,y in zip(aa,bb)if x is not None and y is not None]
    def variance(v):
     if len(v)<2:return None
     m=sum(v)/len(v);return sum((x-m)**2 for x in v)/(len(v)-1)
    vx,vy=variance(valid),variance(ys)
    if len(pairs)<2 or vx is None or vy is None or sqrt(vx)<=2e-5 or sqrt(vy)<=2e-5:out.append(None);continue
    N=len(pairs);mx=sum(x for x,y in pairs)/N;my=sum(y for x,y in pairs)/N;xx=sum((x-mx)**2 for x,y in pairs);yy=sum((y-my)**2 for x,y in pairs);xy=sum((x-mx)*(y-my)for x,y in pairs)
    if xx==0 or yy==0:out.append(None)
    else:
     with localcontext()as ctx:ctx.prec=80;out.append(F(float(dec(xy)/(dec(xx)*dec(yy)).sqrt())))
   else:raise ValueError('NOT_BOUND '+name)
  return out
 return[None if x is None else float(x)for x in ev(tree)]
