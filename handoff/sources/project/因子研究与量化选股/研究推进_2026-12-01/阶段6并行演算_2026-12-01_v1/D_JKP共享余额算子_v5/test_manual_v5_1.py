import json,sys
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from operators_v5_1 import calculate,safe_div,growth,change,InputIssue,RATIOS,CHANGE_FIELDS
from context_v5_1 import PurposeContext,merge
P=Path(__file__).resolve().parent;contract=json.loads((P/'batch_contract_v5_1.json').read_text())
values={'assets':200,'assetsc':80,'cashneq':20,'intangibles':10,'inventory':30,'investmentsc':5,'investmentsnc':15,'liabilities':100,'liabilitiesc':40,'payables':12,'ppnenet':60,'receivables':10}
def context(override=None):
 d={100-lag:{f:{'value':F(v)*scale,'state':'VALID','refs':({'ordinal':lag,'field':f},)}for f,v in values.items()}for lag,scale in[(0,F(1)),(12,F(1,2)),(36,F(1,4))]}
 for(lag,f),v in(override or{}).items():d[100-lag][f]={'value':F(v)if v is not None and not isinstance(v,str)else None,'state':'SOURCE_MISSING'if v is None else v if isinstance(v,str)else'VALID','refs':({'ordinal':lag,'field':f},)}
 return PurposeContext(d,100)
results=[]
def check(name,expected,override=None,count=49,error=None):
 try:
  result=calculate(name,context(override),count);assert error is None and result==expected,(name,result,expected)
 except InputIssue as e:assert error and e.code.startswith(error),(name,e.code,error);result=None
 results.append({'name':name,'expected':str(expected)if expected is not None else None,'expected_error':error,'match':True})
answers={'inv_act':F(3,8),'rec_act':F(1,8),'lt_ppen':F(5,3),'cash_lt':F(1,5),'cl_lt':F(2,5),'ca_cl':F(2),'cash_cl':F(1,2),'cash_at':F(1,10)}
for s in contract['sources']:
 n=s['name']
 if n in answers:want=answers[n]
 else:
  base,suffix=n.split('_gr');h=36 if suffix.startswith('3')else 12
  want=F(values[CHANGE_FIELDS[base]])*(F(3,800)if h==36 else F(1,400))if suffix.endswith('a')else F(3 if h==36 else 1)
 check(n,want)
for n in ['ca_cl','cash_cl','cash_at']:check(n,None,{(0,RATIOS[n][1]):0},error='SOURCE_SAFE_DIV')
check('cash_lt',F(-1,5),{(0,'liabilities'):-100})
check('cash_lt',None,{(0,'cashneq'):-1},error='SOURCE_PREPARER_NEGATIVE_CASH_NULL')
check('cash_at',None,{(0,'assets'):-1},error='HELD_UNBOUND_NEGATIVE_AT_X')
check('ca_cl',None,{(0,'assetsc'):None},error='HELD_UNBOUND_HELPER_FALLBACK')
check('ca_cl',None,{(0,'assetsc'):'REJECTED_FIELD_QUALITY_4'},error='REJECTED_FIELD_QUALITY_4')
check('inv_gr1',None,count=12,error='CACHE_CALENDAR_HISTORY_NOT_ABOVE_12')
check('inv_gr1',F(1),count=13)
check('inv_gr1',None,{(12,'inventory'):0},error='SOURCE_GROWTH_LAG_NOT_POSITIVE')
check('inv_gr1',F(-2),{(0,'inventory'):-15})
check('inv_gr1a',None,{(0,'assets'):0},error='SOURCE_CHANGE_CURRENT_ASSETS_NOT_POSITIVE')
check('inv_gr1a',F(-3,40),{(0,'inventory'):0})
for ann,q,w in [({'value':F(0),'reportperiod':'2020-06-30'},{'value':F(2),'reportperiod':'2020-06-30'},F(0)),({'value':F(0),'reportperiod':'2019-12-31'},{'value':F(2),'reportperiod':'2020-06-30'},F(2)),({'value':F(1),'reportperiod':'2019-12-31'},{'value':None,'reportperiod':'2020-06-30'},F(1))]:
 chosen,reason=merge(ann,q);assert chosen['value']==w;results.append({'name':'merge_'+reason,'match':True})
(P/'manual_checks_v5_1.json').write_text(json.dumps({'status':'PASS','checks':len(results),'data':'ARTIFICIAL_ONLY','results':results,'source_fact_reads':0},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','checks':len(results)}))
