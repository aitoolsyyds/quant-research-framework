import json,sys
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from operators import calculate,Nonfinite,divide
from source_panel import Panel,Cell,Issue
P=Path(__file__).resolve().parent
current={'depamor':12,'ppnenet':120,'assetsc':80,'cashneq':10,'receivables':20,'inventory':20,'liabilitiesc':40,'payables':25}
old={'depamor':6,'ppnenet':100,'assetsc':60,'cashneq':8,'receivables':15,'inventory':10,'liabilitiesc':50,'payables':20}
older=dict(old,assetsc=40,inventory=10,liabilitiesc=60)
def context(name,changes=None,start=88):
 grid={m:{f:Cell(F(v),'VALID',({'reportperiod':str(0 if m==100 else 12 if m>=88 else 24),'field':f,'ordinal':m},))for f,v in(current if m==100 else old if m>=88 else older).items()}for m in range(start,101)}
 for(m,f),v in(changes or{}).items():grid[m][f]=Cell(F(v)if v is not None and not isinstance(v,str)else None,'SOURCE_MISSING'if v is None else v if isinstance(v,str)else'VALID',({'reportperiod':str(0 if m==100 else 12 if m>=88 else 24),'field':f,'ordinal':m},))
 return Panel(grid,100,name)
checks=[]
def check(name,want,changes=None,start=88,error=None):
 ctx=context(name,changes,start)
 try:got=calculate(name,ctx);assert error is None and got==want,(name,got,want)
 except Issue as exc:assert error and exc.code.startswith(error),(name,exc.code,error)
 checks.append({'name':name,'expected':str(want)if want is not None else None,'expected_error':error,'branches':ctx.branches,'match':True})
for name,w in[('depr',F(1,10)),('pchdepr',F(2,3)),('currat',F(2)),('pchcurrat',F(2,3)),('pchquick',F(1,2))]:check(name,w)
check('depr',F(3,25),{(100,'ppnenet'):None})
check('depr',F(1,20),{(100,'depamor'):None})
check('pchdepr',None,{(100,'depamor'):None},error='SOURCE_DEFINED_NULL')
check('depr',None,{(100,'ppnenet'):0},error='SOURCE_EXPLICIT_PPENT_ZERO_NULL')
check('depr',F(-1,10),{(100,'ppnenet'):-120})
check('depr',None,{(100,'ppnenet'):None},start=100,error='HELD_UNBOUND_PPENT_0_001_AMOUNT_UNIT')
check('depr',F(0),{(100,'ppnenet'):None,(100,'depamor'):0},start=100)
check('depr',None,{(100,'ppnenet'):'REJECTED_FIELD_QUALITY_4'},error='REJECTED_FIELD_QUALITY_4')
check('currat',F(2),{(100,'assetsc'):None,(100,'liabilitiesc'):None})
check('currat',F(2),{(100,'cashneq'):'REJECTED_FIELD_QUALITY_4'})
check('currat',None,{(100,'assetsc'):0,(100,'liabilitiesc'):0},error='SOURCE_DEFINED_NULL')
check('pchcurrat',F(0),{(100,'assetsc'):0,(100,'liabilitiesc'):0})
check('pchcurrat',None,{(100,'assetsc'):0,**{(m,'assetsc'):0 for m in range(88,100)}},error='HELD_SOURCE_NONFINITE_NAN')
check('pchcurrat',F(0),{(100,'liabilitiesc'):0,(88,'assetsc'):0,(88,'liabilitiesc'):0})
check('pchcurrat',None,{(100,'liabilitiesc'):0},error='HELD_SOURCE_NONFINITE_INFINITY')
check('pchdepr',None,{(100,'ppnenet'):0},error='HELD_SOURCE_NONFINITE_INFINITY')
check('pchquick',F(0),{(m,'liabilitiesc'):0 for m in range(76,101)},start=76)
check('pchquick',None,{(100,'liabilitiesc'):0},start=76,error='SOURCE_DEFINED_NULL')
check('pchquick',None,{(100,'assetsc'):'REJECTED_NATIVE_financial_nonreliance'},error='REJECTED_NATIVE_financial_nonreliance')
check('depr',None,{(99,'ppnenet'):'REJECTED_FIELD_DOMAIN_2',(100,'ppnenet'):None},error='REJECTED_FFILL_HISTORY_BARRIER')
(P/'manual_checks.json').write_text(json.dumps({'status':'PASS','checks':len(checks),'data':'ARTIFICIAL_ONLY','results':checks,'source_fact_or_quality_reads':0},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','checks':len(checks)}))
