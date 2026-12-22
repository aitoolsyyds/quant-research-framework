"""Exact seven nativehelper expressions; executionrequirescontrollerrole approval."""
from pathlib import Path
import sys
sys.dont_write_bytecode=True
sys.path.append(str(Path(__file__).resolve().parent.parent/'D_JKP共享余额算子_v5'))
from operators_v5_1 import InputIssue,safe_div

def zero_only_source_null(ctx,field,lag=0):
 try:return ctx.read(field,lag)
 except InputIssue as e:
  if e.code.startswith('SOURCE_MISSING_RAW_ROLE'):
   ctx.branches.append('SOURCE_DEFINED_PREPARED_RD_NULL_TO0');return 0
  raise

def component(kind,ctx,lag=0):
 if kind=='OP':return ctx.read('ebitda',lag)+zero_only_source_null(ctx,'rnd',lag)
 if kind=='OPE':return ctx.read('ebitda',lag)-ctx.read('intexp',lag)
 if kind=='TOTAL_COST':return ctx.read('cor',lag)+ctx.read('opex',lag)
 raise ValueError('unknowncomponent')
def calculate(name,ctx,count):
 if name in ('op_at','op_atl1'):
  lag=12 if name=='op_atl1'else 0
  if lag and count<=12:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_12')
  den=ctx.read('assets',lag,role='at_x')
  if den<=0:raise InputIssue('SOURCE_POSITIVE_ASSET_REQUIRED')
  return component('OP',ctx)/den
 if name=='opex_at':return safe_div(component('TOTAL_COST',ctx),ctx.read('assets',role='at_x'),1)
 if name in ('opex_gr1','opex_gr3'):
  h=36 if name.endswith('3')else 12
  if count<=h:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(h))
  old=component('TOTAL_COST',ctx,h)
  if old<=0:raise InputIssue('SOURCE_OLD_TOTAL_COST_NOT_POSITIVE')
  return component('TOTAL_COST',ctx)/old-1
 if name in ('ope_gr1a','ope_gr3a'):
  h=36 if name=='ope_gr3a'else 12
  if count<=h:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(h))
  return safe_div(component('OPE',ctx)-component('OPE',ctx,h),ctx.read('assets',role='at_x'),3)
 raise ValueError('unregisteredname')
