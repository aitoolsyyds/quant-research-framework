"""Artificial only: observed production helpers, not expected real-value producer."""
from pathlib import Path
from fractions import Fraction as F
import importlib.util, json, sys
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent
D=H.parent/'D_JKP流量比率算子_v10'
sys.path.insert(0,str(D))
spec=importlib.util.spec_from_file_location('b_artificial_flow_context',D/'flow_context.py')
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
from operators_v5_1 import safe_div,InputIssue
checks=[]
def cell(v,state='VALID'):return {'value':None if v is None else F(v),'state':state,'refs':()}
def check(name,condition):assert condition,name;checks.append(name)
months=[2020*12+2,2020*12+5,2020*12+8,2020*12+11]
rows={mm:{'revenue':cell(i+1),'assets':cell(100+i)} for i,mm in enumerate(months)}
labels={mm:'2020-Q'+str(i+1) for i,mm in enumerate(months)}
result,_=m.strict_four_quarters(rows,labels)
check('4Q_flow_sum_10',result[months[-1]]['revenue']['value']==10)
check('balance_endpoint_103_not_sum406',result[months[-1]]['assets']['value']==103)
check('first3_quarters_not_ready',all(result[mm]['revenue']['state']=='CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT' for mm in months[:3]))
missing={k:v for k,v in rows.items() if k!=months[1]}
result,_=m.strict_four_quarters(missing,{k:v for k,v in labels.items() if k in missing})
check('missing_quarter_not_compressed',result[months[-1]]['revenue']['state']=='CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT')
badlabels=labels|{months[1]:'2020-Q3'}
result,_=m.strict_four_quarters(rows,badlabels)
check('duplicate_fiscal_index_rejected',result[months[-1]]['revenue']['state']=='CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT')
bad={k:dict(v) for k,v in rows.items()};bad[months[1]]['revenue']=cell(None,'REJECTED_FIELD_QUALITY_4')
result,_=m.strict_four_quarters(bad,labels)
check('bad_quality_not_zero_or_missing',result[months[-1]]['revenue']['state']=='REJECTED_FIELD_QUALITY_4')
bad[months[1]]['revenue']=cell(None,'SOURCE_MISSING');result,_=m.strict_four_quarters(bad,labels)
check('Q4_missing_not_invent_YTD',result[months[-1]]['revenue']['state']=='HELD_SOURCE_Q4_YTD_FALLBACK_UNBOUND')
record={0:{'gp':cell(None,'SOURCE_MISSING'),'revenue':cell(100),'cor':cell(70)}}
ctx=m.PurposeContext(record,0,'ARY');check('annual_true_NULL_GP_fallback30',ctx.gross_profit()==30)
record[0]['gp']=cell(None,'REJECTED_FIELD_QUALITY_4')
try:m.PurposeContext(record,0,'ARY').gross_profit()
except InputIssue as e:check('annual_bad_GP_never_fallback',e.code.startswith('REJECTED'))
else:raise AssertionError('BAD_GP')
record[0]['gp']=cell(999)
check('quarter_ignores_native_GP_uses_revenue_minus_cor',m.PurposeContext(record,0,'ARQ').gross_profit()==30)
check('annual_prefers_native_GP',m.PurposeContext(record,0,'ARY').gross_profit()==999)
for mode,den,accepted in [(1,-2,True),(1,0,False),(3,0,False),(3,-2,False),(3,2,True)]:
 try:v=safe_div(F(4),F(den),mode)
 except InputIssue:check('safe_div_'+str(mode)+'_'+str(den),not accepted)
 else:check('safe_div_'+str(mode)+'_'+str(den),accepted and v==F(4,den))
a={'value':F(1),'reportperiod':'2020-06-30','dimension':'ARY'}
q={'value':F(2),'reportperiod':'2020-06-30','dimension':'ARQ'}
check('equal_date_prefers_annual',m.merge(a,q)[0]['dimension']=='ARY')
check('newer_valid_quarter_selected',m.merge(a,q|{'reportperiod':'2020-09-30'})[0]['dimension']=='ARQ')
check('newer_NULL_quarter_preserves_annual',m.merge(a,q|{'value':None,'reportperiod':'2020-09-30'})[0]['dimension']=='ARY')
check('annual_NULL_selects_quarter',m.merge(a|{'value':None},q)[0]['dimension']=='ARQ')
(H/'boundary_checks.json').write_text(json.dumps({'status':'PASS_ARTIFICIAL_HELPER_BOUNDARIES','checks':checks,'count':len(checks),'real_value_recompute_dependency':False,'source_body_reads':0,'exit':0},indent=2)+'\n')
print(len(checks),'PASS')
