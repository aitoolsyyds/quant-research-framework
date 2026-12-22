import json
from pathlib import Path
from fractions import Fraction as F
from operators import calculate,InputIssue
from composite_context import PurposeContext
P=Path(__file__).resolve().parent
values={'assets':200,'assetsc':80,'cashneq':20,'intangibles':10,'inventory':30,'investmentsc':5,'investmentsnc':15,'liabilitiesc':40,'receivables':10,'workingcapital':999}
def context(field,state):
 grid={100-lag:{f:{'value':F(v),'state':'VALID','refs':({'field':f},)}for f,v in values.items()}for lag in(0,12,36)};grid[100][field]['state']=state;return PurposeContext(grid,100)
results=[]
for name,field,state,error in [('fna_gr1a','investmentsnc','REJECTED_FIELD_DOMAIN_2','REJECTED_FIELD_DOMAIN_2'),('ncoa_gr1a','investmentsnc','REJECTED_NATIVE_financial_nonreliance','REJECTED_NATIVE_financial_nonreliance'),('aliq_at','intangibles','REJECTED_FIELD_QUALITY_4','REJECTED_FIELD_QUALITY_4')]:
 try:calculate(name,context(field,state),49);raise AssertionError('must reject')
 except InputIssue as exc:assert exc.code.startswith(error);results.append({'name':name,'case':state,'match':True})
for name,want in [('caliq_cl',F(5,4)),('fna_gr1a',F(0))]:
 actual=calculate(name,context('cashneq','REJECTED_FIELD_QUALITY_4'),49);assert actual==want;results.append({'name':name,'case':'unusedbadcash_notblanketrowdrop','expected':str(want),'match':True})
(P/'additional_guard_checks.json').write_text(json.dumps({'status':'PASS','checks':len(results),'ARTIFICIAL_ONLY':True,'results':results},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','checks':len(results)}))
