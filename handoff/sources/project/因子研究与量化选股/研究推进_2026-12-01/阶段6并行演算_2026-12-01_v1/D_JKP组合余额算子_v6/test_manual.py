import sys,json
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from operators import calculate,InputIssue
from composite_context import PurposeContext
P=Path(__file__).resolve().parent
values={'assets':200,'assetsc':80,'cashneq':20,'intangibles':10,'inventory':30,'investmentsc':5,'investmentsnc':15,'liabilitiesc':40,'receivables':10,'workingcapital':999}
def context(changes=None):
 d={100-h:{f:{'value':F(v)*scale,'state':'VALID','refs':({'field':f,'ordinal':h},)}for f,v in values.items()}for h,scale in[(0,F(1)),(12,F(1,2)),(36,F(1,4))]}
 for(h,f),v in(changes or{}).items():d[100-h][f]={'value':F(v)if v is not None and not isinstance(v,str)else None,'state':'SOURCE_MISSING'if v is None else v if isinstance(v,str)else'VALID','refs':({'field':f,'ordinal':h},)}
 return PurposeContext(d,100)
checks=[]
def check(name,want,changes=None,count=49,error=None):
 ctx=context(changes)
 try:got=calculate(name,ctx,count);assert error is None and got==want,(name,got,want)
 except InputIssue as e:assert error and e.code.startswith(error),(name,e.code,error)
 checks.append({'name':name,'expected':str(want)if want is not None else None,'error':error,'branches':ctx.branches,'match':True})
for name in ['coa_gr1a','coa_gr3a','ncoa_gr1a','ncoa_gr3a','fna_gr1a','fna_gr3a','nwc_gr1a','nwc_gr3a']:
 base,suffix=name.split('_gr');component={'coa':60,'ncoa':105,'fna':20,'nwc':40}[base];check(name,F(component)*(F(3,800)if suffix=='3a'else F(1,400)))
check('aliq_at',F(6,5));check('caliq_cl',F(5,4));check('nwc_at',F(1,5))
check('fna_gr1a',F(1,20),{(0,'cashneq'):-9999})
check('coa_gr1a',F(3,20),{(0,'investmentsc'):999999})
check('nwc_at',F(1,5),{(0,'workingcapital'):-999999})
check('fna_gr1a',F(0),{(h,f):None for h in[0,12]for f in['investmentsc','investmentsnc']})
check('ncoa_gr1a',F(3,10),{(0,'investmentsnc'):None,(12,'investmentsnc'):None})
check('fna_gr1a',None,{(0,'investmentsnc'):'REJECTED_FIELD_QUALITY_4'},error='REJECTED_FIELD_QUALITY_4')
check('nwc_at',None,{(0,'assetsc'):None},error='HELD_UNBOUND_HELPER_FALLBACK_assetsc')
check('caliq_cl',F(3,4),{(0,'inventory'):None})
check('caliq_cl',None,{(0,'assetsc'):None},error='HELD_UNBOUND_HELPER_FALLBACK_assetsc')
check('aliq_at',None,count=12,error='CACHE_CALENDAR_HISTORY_NOT_ABOVE_12')
check('aliq_at',None,{(12,'assets'):0},error='SOURCE_SAFE_DIV_DENOMINATOR_NULL')
check('aliq_at',F(1,5),{(0,'assets'):0})
check('aliq_at',F(5,4),{(0,'intangibles'):None})
check('aliq_at',None,{(0,'assets'):-1},error='HELD_UNBOUND_NEGATIVE_AT_X')
check('caliq_cl',None,{(0,'inventory'):'REJECTED_FIELD_QUALITY_4'},error='REJECTED_FIELD_QUALITY_4')
check('nwc_gr3a',None,count=36,error='CACHE_CALENDAR_HISTORY_NOT_ABOVE_36')
(P/'manual_checks.json').write_text(json.dumps({'status':'PASS','checks':len(checks),'data':'ARTIFICIAL_ONLY','results':checks,'source_fact_reads':0},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','checks':len(checks)}))
