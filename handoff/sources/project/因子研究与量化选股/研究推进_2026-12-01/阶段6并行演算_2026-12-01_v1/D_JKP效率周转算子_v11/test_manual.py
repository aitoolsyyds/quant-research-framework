import json,sys
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from operators import calculate,mean_year
from flow_context import PurposeContext,strict_four_quarters,InputIssue
P=Path(__file__).resolve().parent;checks=[]
def cell(v,state='VALID'):return {'value':F(v)if v is not None else None,'state':state,'refs':()}
now={k:cell(v)for k,v in {'assets':100,'revenue':200,'cor':100,'inventory':20,'receivables':40,'payables':30}.items()};old={k:cell(v)for k,v in {'assets':60,'revenue':100,'cor':80,'inventory':10,'receivables':20,'payables':10}.items()}
def ctx(n=None,o=None,dim='ARQ'):return PurposeContext({24000:n or now,23988:o or old},24000,dim)
answers={'at_turnover':F(5,2),'inv_days':F(219,4),'inv_turnover':F(20,3),'rec_days':F(219,4),'rec_turnover':F(20,3),'ap_days':F(73),'ap_turnover':F(11,2),'cash_conversion':F(73,2),'saleq_gr1':F(1)}
for n,w in answers.items():
 got=calculate(n,ctx(),25);assert got==w;checks.append({'case':n,'expected':str(w),'actual':str(got),'pass':True})
for which,want in [('current',F(10)),('lagged',F(20))]:
 n=dict(now);o=dict(old);(n if which=='current'else o)['inventory']=cell(None,'SOURCE_MISSING');got=mean_year(ctx(n,o),'inventory');assert got==want;checks.append({'case':'mean_trueNULL_'+which,'expected':str(want),'pass':True})
for state,prefix in [('REJECTED_FIELD_QUALITY_4','REJECTED_'),('REJECTED_NATIVE_nonreliance','REJECTED_')]:
 n=dict(now);n['inventory']=cell(None,state)
 try:mean_year(ctx(n),'inventory');raise AssertionError('bad input escaped')
 except InputIssue as e:assert e.code.startswith(prefix);checks.append({'case':'mean_no_fallback_'+state,'pass':True})
try:mean_year(PurposeContext({24000:now},24000,'ARQ'),'inventory');raise AssertionError('cacheabsence escaped')
except InputIssue as e:assert e.code.startswith('CACHE_');checks.append({'case':'cache_gap_not_sourceNULL','pass':True})
n=dict(now);n['payables']=cell(200)
try:calculate('cash_conversion',ctx(n),25);raise AssertionError('negativecycle escaped')
except InputIssue as e:assert e.code=='SOURCE_CASH_CONVERSION_NEGATIVE_FILTER_NULL';checks.append({'case':'negative_cashcycle_sourceNULL','pass':True})
for name,n,o,dim,code in [('saleq_gr1',now,old,'ARY','SOURCE_ANNUAL_'),('saleq_gr1',now,dict(old,revenue=cell(0)),'ARQ','SOURCE_LAG_'),('inv_turnover',dict(now,inventory=cell(0)),dict(old,inventory=cell(0)),'ARQ','SOURCE_')]:
 try:calculate(name,ctx(n,o,dim),25);raise AssertionError('branch escaped')
 except InputIssue as e:assert e.code.startswith(code);checks.append({'case':name+code,'reason':e.code,'pass':True})
n=dict(now);n['revenue']=cell(-5);o=dict(old);o['revenue']=cell(10);assert calculate('saleq_gr1',ctx(n,o),25)==F(-3,2);checks.append({'case':'raw_sale_qtr_negative_current_not_TTM_cleaned','pass':True})
try:calculate('at_turnover',ctx(),12);raise AssertionError('count12 escaped')
except InputIssue as e:assert e.code=='CACHE_CALENDAR_HISTORY_NOT_ABOVE_12';checks.append({'case':'calendar_count12_rejected','pass':True})
months=[24002,24005,24008,24011];labels=dict(zip(months,['2000-Q1','2000-Q2','2000-Q3','2000-Q4']));records={m:{'revenue':cell(i),'assets':cell(100+i)}for m,i in zip(months,[1,2,3,4])};r,_=strict_four_quarters(records,labels);assert r[months[-1]]['revenue']['value']==10 and r[months[-1]]['assets']['value']==104;checks.append({'case':'flow4Q_vs_balance_not_summed','pass':True})
# Non-calendar fiscalyear labels with omittedQ2 never compress to four reports.
labels[months[1]]='1999-Q4';r,_=strict_four_quarters(records,labels);assert r[months[-1]]['revenue']['value']is None;checks.append({'case':'missingfiscalquarter_no_compression','pass':True})
(P/'manual_checks.json').write_text(json.dumps({'status':'PASS','checks':checks,'artificial_only':True},ensure_ascii=False,indent=2)+'\n');print('PASS',len(checks))
