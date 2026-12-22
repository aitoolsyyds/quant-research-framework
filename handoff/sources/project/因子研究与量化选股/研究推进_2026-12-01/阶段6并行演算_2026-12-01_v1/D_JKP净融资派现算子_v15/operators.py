from flow_context import InputIssue
from operators_v5_1 import safe_div

def component(kind,ctx,lag=0):
 if kind=='eqnetis':return ctx.read('ncfcommon',lag)
 if kind=='dbnetis':return ctx.read('ncfdebt',lag)
 if kind=='netis':return ctx.read('ncfcommon',lag)+ctx.read('ncfdebt',lag)
 if kind=='eqnpo':
  dividend=ctx.read('ncfdiv',lag)
  if dividend>0:raise InputIssue('HELD_POSITIVE_NCFDIV_SIGN_REVERSAL_UNRESOLVED')
  return -dividend-ctx.read('ncfcommon',lag)
 raise ValueError('unknowncomponent'+kind)
def calculate(name,ctx,count):
 if name.endswith('_at'):return safe_div(component(name[:-3],ctx),ctx.read('assets',role='at_x'),1)
 kind,suffix=name.split('_gr');h=36 if suffix=='3a'else 12
 if count<=h:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(h))
 return safe_div(component(kind,ctx)-component(kind,ctx,h),ctx.read('assets',role='at_x'),3)
