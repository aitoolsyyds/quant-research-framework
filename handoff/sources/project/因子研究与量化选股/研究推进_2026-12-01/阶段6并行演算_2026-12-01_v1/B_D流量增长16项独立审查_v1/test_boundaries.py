"""New growth guards only; shared selectors/clock/merge remain reused and REAL-independent."""
from pathlib import Path
from fractions import Fraction as F
import sys,json,importlib.util
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;D=H.parent/'D_JKP流量增长算子_v12';sys.path.insert(0,str(D))
s=importlib.util.spec_from_file_location('b_growth_artificial',D/'operators.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
from flow_context import PurposeContext,strict_four_quarters
checks=[]
def cell(x,state='VALID'):return {'value':F(x)if x is not None else None,'state':state,'refs':()}
def ctx(rows,dim='ARY'):return PurposeContext(rows,36,dim)
def check(name,ok):assert ok,name;checks.append(name)
def reject(name,fn,prefix):
 try:fn()
 except m.InputIssue as e:check(name,e.code.startswith(prefix))
 else:raise AssertionError(name)
rows={t:{'assets':cell(100),'revenue':cell(v),'cor':cell(2),'gp':cell(9),'depamor':cell(-2 if t!=36 else 2),'sgna':cell(-1 if t==36 else 1)}for t,v in [(0,5),(24,10),(36,20)]}
check('growth12_not36',m.calculate('sale_gr1',ctx(rows),37)==1)
check('growth36_exact_calendar',m.calculate('sale_gr3',ctx(rows),37)==3)
check('scaled_negative_lag_allowed',m.calculate('dp_gr1a',ctx(rows),37)==F(1,25))
check('unrestricted_current_SGNA_negative',m.calculate('sga_gr1',ctx(rows),37)==-2)
for old in [0,-2]:
 bad={k:dict(v)for k,v in rows.items()};bad[24]['cor']=cell(old)
 reject('ordinary_old_positive_required_'+str(old),lambda:m.calculate('cogs_gr1',ctx(bad),37),'SOURCE_LAG_FLOW_NOT_POSITIVE')
reject('count12_excluded',lambda:m.calculate('sale_gr1',ctx(rows),12),'CACHE_CALENDAR_HISTORY_NOT_ABOVE_12')
reject('count36_excluded',lambda:m.calculate('sale_gr3',ctx(rows),36),'CACHE_CALENDAR_HISTORY_NOT_ABOVE_36')
bad={k:dict(v)for k,v in rows.items()};bad[36]['assets']=cell(0)
reject('current_assets_zero_NULL',lambda:m.calculate('dp_gr1a',ctx(bad),37),'SOURCE_CURRENT_ASSET_NOT_POSITIVE')
bad[36]['assets']=cell(-1)
reject('negative_assets_helper_HELD',lambda:m.calculate('dp_gr1a',ctx(bad),37),'HELD_UNBOUND_NEGATIVE_AT_X_FALLBACK')
bad={k:dict(v)for k,v in rows.items()};bad[24]['depamor']=cell(None,'REJECTED_FIELD_QUALITY_4')
reject('bad_lag_not_zero',lambda:m.calculate('dp_gr1a',ctx(bad),37),'REJECTED_FIELD_QUALITY_4')
reject('missing_exactlag_not_nearest',lambda:m.calculate('sale_gr1',ctx({k:v for k,v in rows.items()if k!=24}),37),'CACHE_EXACT_REPORT_MONTH_ABSENT')
check('quarter_GP_ignores_GP999_uses_sales_minusCOGS',m.calculate('gp_gr1a',ctx(rows,'ARQ'),37)==F(1,10))
check('annual_GP_native_priority',m.calculate('gp_gr1a',ctx(rows),37)==0)
months=[2020*12+2,2020*12+5,2020*12+8,2020*12+11]
quarter={mm:{'sgna':cell(i+1),'depamor':cell(2*(i+1)),'assets':cell(100+i)}for i,mm in enumerate(months)}
labels={mm:'2020-Q'+str(i+1)for i,mm in enumerate(months)};combined,_=strict_four_quarters(quarter,labels)
check('SGNA_is_flow_sum10',combined[months[-1]]['sgna']['value']==10)
check('DP_is_flow_sum20',combined[months[-1]]['depamor']['value']==20)
check('assets_endpoint_not_flow_sum',combined[months[-1]]['assets']['value']==103)
(H/'boundary_checks.json').write_text(json.dumps({'status':'PASS_NEW_GROWTH_BOUNDARIES','count':len(checks),'checks':checks,'REAL_cache_reads':0,'exit':0},indent=2)+'\n');print(len(checks),'PASS')
