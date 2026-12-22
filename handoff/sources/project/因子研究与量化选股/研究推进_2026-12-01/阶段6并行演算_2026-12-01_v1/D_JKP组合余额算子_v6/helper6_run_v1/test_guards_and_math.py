import json,sys,hashlib
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from operators import calculate,InputIssue
from composite_context import PurposeContext
from signed_role_delta import SignedRoleDelta
P=Path(__file__).resolve().parent;RUN=P.parents[2];BOARD=RUN.parent;C=json.loads((P/'batch_contract.json').read_text());sys.path.insert(0,str(RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1'));from reader import Stage5Reader
approval=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';ap={'path':str(approval),'sha256':hashlib.sha256(approval.read_bytes()).hexdigest()};guard=SignedRoleDelta(C,Stage5Reader(),ap);positive=guard.preflight();checks=[]
s=C['sources'][0];role=next(r for r in s['role_bindings']if r['delta']=='CONTROLLER_SIGNED_HELPER_OPERANDS');base={'source_id':s['source_id'],'role':role['input'],'fields':role['effective_fields'],'identity':guard.identity,**C['role_delta_scope']}
for label,changed in [('foreign_source',{'source_id':'JKP153:cash_at'}),('old_nativeaggregate_binding',{'fields':role['registered_fields']}),('wrong_purpose',{'purpose':'effect'}),('wrong_period',{'period_id':'201001.0'}),('early_clock',{'decision_at':'2020-12-01T00:00:00+00:00'}),('wrong_currencyclaim',{'unit_scope':'HISTORICAL_USD_FX_VERIFIED'}),('wrong_dimension',{'ar_dimensions':['ART']}),('wrong_registry',{'identity':{'registry_sha256':'bad','registry_version':'bad'}})]:
 try:guard.check(**dict(base,**changed));raise AssertionError('must reject '+label)
 except ValueError:checks.append({'guard':label,'rejected':True})
values={'assets':200,'assetsc':80,'cashneq':20,'investmentsnc':15,'liabilities':100,'liabilitiesc':40,'assetsnc':9999,'liabilitiesnc':9999}
def context(changes=None):
 d={100-lag:{f:{'value':F(v)*scale,'state':'VALID','refs':({'ordinal':lag,'field':f},)}for f,v in values.items()}for lag,scale in[(0,F(1)),(12,F(1,2)),(36,F(1,4))]}
 for(lag,f),value in(changes or{}).items():d[100-lag][f]={'value':F(value)if value is not None and not isinstance(value,str)else None,'state':'SOURCE_MISSING'if value is None else value if isinstance(value,str)else'VALID','refs':({'ordinal':lag,'field':f},)}
 return PurposeContext(d,100)
def check(name,want,changes=None,error=None,count=49):
 ctx=context(changes)
 try:got=calculate(name,ctx,count);assert error is None and got==want,(name,got,want)
 except InputIssue as exc:assert error and exc.code.startswith(error),(name,exc.code,error)
 checks.append({'name':name,'expected':str(want)if want is not None else None,'error':error,'match':True})
for name,want in [('nca_gr1',F(1)),('nca_gr3',F(3)),('ncl_gr1',F(1)),('ncl_gr3',F(3)),('oa_gr1a',F(33,80)),('oa_gr3a',F(99,160))]:check(name,want)
check('oa_gr1a',None,{(0,'assetsc'):None},error='HELD_UNBOUND_HELPER_FALLBACK_assetsc')
check('nca_gr1',None,{(0,'assetsc'):'REJECTED_FIELD_QUALITY_4'},error='REJECTED_FIELD_QUALITY_4')
check('ncl_gr1',None,{(12,'liabilitiesc'):None},error='HELD_UNBOUND_HELPER_FALLBACK_liabilitiesc')
check('oa_gr1a',None,{(0,'investmentsnc'):'REJECTED_FIELD_DOMAIN_2'},error='REJECTED_FIELD_DOMAIN_2')
check('oa_gr1a',F(9,20),{(0,'investmentsnc'):None,(12,'investmentsnc'):None})
check('nca_gr1',F(1),{(0,'assetsnc'):-999999,(12,'assetsnc'):0})
check('ncl_gr1',F(1),{(0,'liabilitiesnc'):-999999,(12,'liabilitiesnc'):0})
check('nca_gr3',None,count=36,error='CACHE_CALENDAR_HISTORY_NOT_ABOVE_36')
(P/'manual_checks.json').write_text(json.dumps({'status':'PASS','checks':len(checks),'guard_checks':8,'math_and_null_checks':14,'ARTIFICIAL_ONLY':True,'results':checks,'preflight_guards':positive,'source_fact_or_quality_reads':0},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','checks':len(checks),'guard_entries':len(positive['decisions'])}))
