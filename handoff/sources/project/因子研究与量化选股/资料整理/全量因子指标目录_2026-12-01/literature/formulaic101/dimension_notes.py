"""Symbolic units only. P=price per share,Q=share quantity;no market computation."""
from fractions import Fraction
ZERO=(Fraction(0),Fraction(0))
def literal0(a):return a['kind']=='number' and Fraction(a['literal'])==0
def dim(a):
 k=a['kind'];warn=[]
 if k=='number':return ZERO,warn
 if k=='input':
  n=a['name'];return ((Fraction(1),Fraction(0)) if n in ['open','close','high','low','vwap'] else (Fraction(0),Fraction(1)) if n=='volume' else (Fraction(1),Fraction(1)) if n=='cap' or n.startswith('adv') else ZERO),warn
 if k=='unary':return dim(a['x'])
 if k=='conditional':
  dc,wc=dim(a['condition']);dy,wy=dim(a['yes']);dn,wn=dim(a['no']);warn=wc+wy+wn
  if dy!=dn and not literal0(a['yes']) and not literal0(a['no']):warn+=['条件分支返回不同量纲；不可宣传统一经济单位或跨币种尺度不变'];return None,warn
  return dn if literal0(a['yes']) else dy,warn
 if k=='binary':
  dl,wl=dim(a['left']);dr,wr=dim(a['right']);warn=wl+wr;op=a['op']
  if op in ['+','-','<','>','<=','>=','==','!=']:
   if dl!=dr and not literal0(a['left']) and not literal0(a['right']):warn+=['加减/比较含不同量纲或固定数值阈值：需绑定原价格/货币/股数单位；非自动无效，但不能暗换单位']
   if op in ['<','>','<=','>=','==','!=']:return ZERO,warn
   return dl if dl==dr or literal0(a['right']) else dr if literal0(a['left']) else None,warn
  if op in ['||','&&']:return ZERO,warn
  if op in ['*','/']:
   if dl is None or dr is None:return None,warn
   return tuple(x+y if op=='*' else x-y for x,y in zip(dl,dr)),warn
  if op=='^':
   if dr!=ZERO:warn+=['幂指数来自带价格等量纲的字段，必须保留数值单位约定，不主张尺度不变']
   if a['right']['kind']=='number' and dl is not None:return tuple(x*Fraction(a['right']['literal']) for x in dl),warn
   return ZERO if dl==ZERO else None,warn
 if k=='call':
  name=a['name'];args=a['args'];children=[dim(x) for x in args];warn=[w for d,ws in children for w in ws];ds=[d for d,ws in children]
  if name in ['rank','ts_rank','ts_argmax','ts_argmin','correlation','scale','sign']:return ZERO,warn
  if name=='log':
   if ds[0]!=ZERO:warn+=['对有量纲量取对数须固定输入单位；差分对数可消除常数尺度但原树定义域仍保留']
   return ZERO,warn
  if name=='covariance':
   return (tuple(x+y for x,y in zip(ds[0],ds[1])) if ds[0] is not None and ds[1] is not None else None),warn
  if name=='signedpower':
   if ds[1]!=ZERO:warn+=['signedpower指数含量纲，普通幂与符号幂解释均需固定数值单位']
   return tuple(x*Fraction(args[1]['literal']) for x in ds[0]) if args[1]['kind']=='number' and ds[0] is not None else ZERO if ds[0]==ZERO else None,warn
  if name=='product':
   n=int(Fraction(args[1]['literal']));return tuple(x*n for x in ds[0]) if ds[0] is not None else None,warn
  if name in ['min','max'] and args[-1]['kind']!='number':return ds[0] if ds[0]==ds[1] else None,warn+['min/max重载未定，量纲匹配本身不解决算子定义']
  return ds[0],warn
 raise ValueError(k)
def annotations(tree):
 d,ws=dim(tree);text='无量纲数学分数（秩、相关、归一或价格/量比例）；不是已校准预期收益率'
 if d is None:text='源式含不同量纲相加/分支或未定幂域，不能赋统一经济单位；需绑定源数值单位后再定义实现'
 elif d==(1,0):text='价格/股的差额尺度；币种和拆股基准改变会改变数值'
 elif d==(-1,0):text='价格/股的倒数尺度；不是收益率'
 elif d!=ZERO:text='形式量纲P^'+str(d[0])+'·Q^'+str(d[1])+'（P=价格/股，Q=股数）'
 return dict(output_unit=text,symbolic_dimension=None if d is None else [str(x) for x in d],warnings=list(dict.fromkeys(ws)),interpretation='只做元数据量纲核对；量纲混合不等实证无效，但不能自动宣称尺度不变或修换原定义')
