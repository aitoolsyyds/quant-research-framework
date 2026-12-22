from fractions import Fraction as F
from flow_context import InputIssue
from operators_v5_1 import safe_div

def gp(ctx,lag=0):
 if ctx.dimension=='ARY':
  try:return ctx.read('gp',lag)
  except InputIssue as e:
   if not e.code.startswith('SOURCE_MISSING_RAW_ROLE'):raise
 return ctx.read('revenue',lag)-ctx.read('cor',lag)
def calculate(name,ctx,count):
 def read(field,lag=0):return gp(ctx,lag)if field=='gp'else ctx.read(field,lag)
 if name in('dsale_dinv','dsale_drec','dgp_dsale','dsale_dsga'):
  if count<=24:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_24')
  def ce(field):
   current=read(field);old12=read(field,12);old24=read(field,24);den=old12+old24
   if den<=0:raise InputIssue('SOURCE_CE_OLD_SUM_NOT_POSITIVE')
   return 2*current/den-1
  a,b={'dsale_dinv':('revenue','inventory'),'dsale_drec':('revenue','receivables'),'dgp_dsale':('gp','revenue'),'dsale_dsga':('revenue','sgna')}[name]
  return ce(a)-ce(b)
 if name=='sale_nwc':return safe_div(ctx.read('revenue'),ctx.read('assetsc',role='ca_x')-ctx.read('liabilitiesc',role='cl_x'),3)
 if name=='profit_cl':return safe_div(ctx.read('ebitda'),ctx.read('liabilitiesc',role='cl_x'),1)
 if name=='rd5_at':
  if count<=48:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_48')
  # Nativepurpose failures never sourceNULL0; sourceweightedR&Dstrictsum.
  value=sum((F(5-i,5)*ctx.read('rnd',12*i)for i in range(5)),F(0));return safe_div(value,ctx.read('assets',role='at_x'),3)
 if name in('ocf_at','ocf_cl','ocf_sale','fincf_at'):
  flow='ncff'if name=='fincf_at'else'ncfo';den='assets'if name.endswith('_at')else'liabilitiesc'if name.endswith('_cl')else'revenue';role={'assets':'at_x','liabilitiesc':'cl_x'}.get(den,'raw');return safe_div(ctx.read(flow),ctx.read(den,role=role),3 if name=='ocf_at'else 1)
 if name in('ocf_at_chg1','cfoa_ch5'):
  h=60 if name=='cfoa_ch5'else 12
  if count<=h:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(h))
  a=safe_div(ctx.read('ncfo'),ctx.read('assets',role='at_x'),3);b=safe_div(ctx.read('ncfo',h),ctx.read('assets',h,role='at_x'),3);return a-b
 if name.startswith(('ocf_gr','fincf_gr')):
  h=36 if '_gr3' in name else 12
  if count<=h:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(h))
  field='ncff'if name.startswith('fincf')else'ncfo';now=ctx.read(field);old=ctx.read(field,h);return safe_div(now-old,ctx.read('assets',role='at_x'),3)
 raise ValueError('unregistered'+name)
