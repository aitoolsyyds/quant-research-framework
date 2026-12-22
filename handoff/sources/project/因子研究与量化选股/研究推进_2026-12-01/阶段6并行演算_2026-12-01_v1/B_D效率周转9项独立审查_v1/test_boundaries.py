"""Artificial source-literal examples against frozen helpers; REAL oracle stays independent."""
from pathlib import Path
from fractions import Fraction as F
import importlib.util, json, sys
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent
D=H.parent/'D_JKP效率周转算子_v11'
sys.path.insert(0,str(D))
sp=importlib.util.spec_from_file_location('b_efficiency_artificial_operators',D/'operators.py')
m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m)
from flow_context import PurposeContext
checks=[]
def cell(v,state='VALID'):return {'value':F(v) if v is not None else None,'state':state,'refs':()}
def record(**kwargs):return {k:cell(v) for k,v in kwargs.items()}
def ctx(rows,dim='ARQ'):return PurposeContext(rows,12,dim)
def check(name,ok):assert ok,name;checks.append(name)
def rejects(name,fn,prefix):
 try:fn()
 except m.InputIssue as e:check(name,e.code.startswith(prefix))
 else:raise AssertionError(name)
base={12:record(inventory=10,payables=2,receivables=5,assets=100,revenue=20,cor=8),0:record(inventory=6,payables=2,receivables=3,assets=80,revenue=10,cor=5)}
for name,want in [('at_turnover',F(2,9)),('inv_turnover',F(1)),('rec_turnover',F(5)),('ap_turnover',F(6)),('inv_days',F(365)),('rec_days',F(73)),('ap_days',F(365,4)),('cash_conversion',F(1387,4))]:
 check('literal_'+name,m.calculate(name,ctx(base),13)==want)
missing={k:dict(v) for k,v in base.items()};missing[12]['inventory']=cell(None,'SOURCE_MISSING')
check('mean_true_sourceNULL_uses_lag6',m.mean_year(ctx(missing),'inventory')==6)
missing[0]['inventory']=cell(None,'SOURCE_MISSING')
rejects('both_sourceNULL_not_zero',lambda:m.mean_year(ctx(missing),'inventory'),'SOURCE_MEAN_YEAR_BOTH_NULL')
rejects('cache_gap_no_meanfallback',lambda:m.mean_year(ctx({12:base[12]}),'inventory'),'CACHE_EXACT_REPORT_MONTH_ABSENT')
bad={k:dict(v) for k,v in base.items()};bad[0]['inventory']=cell(None,'REJECTED_FIELD_QUALITY_4')
rejects('quality_bad_no_meanfallback',lambda:m.mean_year(ctx(bad),'inventory'),'REJECTED_FIELD_QUALITY_4')
rejects('count12_not_above12',lambda:m.calculate('inv_days',ctx(base),12),'CACHE_CALENDAR_HISTORY_NOT_ABOVE_12')
zero={k:dict(v)for k,v in base.items()};zero[12]['cor']=cell(0)
rejects('zero_flow_denominator_no_fill',lambda:m.calculate('cash_conversion',ctx(zero),13),'SOURCE_SAFE_DIV_DENOMINATOR_NULL')
neutral={t:record(inventory=1,payables=1,receivables=0,assets=1,revenue=10,cor=10)for t in [0,12]}
check('CCC_exact_zero_kept',m.calculate('cash_conversion',ctx(neutral),13)==0)
negative={k:dict(v)for k,v in neutral.items()}
for v in negative.values():v['payables']=cell(2)
rejects('CCC_negative_returns_NULL_exception',lambda:m.calculate('cash_conversion',ctx(negative),13),'SOURCE_CASH_CONVERSION_NEGATIVE_FILTER_NULL')
quarter={12:record(revenue=-2),0:record(revenue=4)}
check('single_quarter_negative_current_not_TTMfiltered',m.calculate('saleq_gr1',ctx(quarter),13)==F(-3,2))
rejects('annual_saleq_explicitNULL',lambda:m.calculate('saleq_gr1',ctx(quarter,'ARY'),13),'SOURCE_ANNUAL_SALE_QTR_EXPLICIT_NULL')
quarter[0]['revenue']=cell(0)
rejects('singlequarter_lag_must_positive',lambda:m.calculate('saleq_gr1',ctx(quarter),13),'SOURCE_LAG_QUARTER_SALE_NOT_POSITIVE')
(H/'boundary_checks.json').write_text(json.dumps({'status':'PASS_ARTIFICIAL_SOURCE_GUARDS','count':len(checks),'checks':checks,'exit':0},indent=2)+'\n')
print(len(checks),'PASS')
