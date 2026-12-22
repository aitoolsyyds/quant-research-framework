import json,sys
from pathlib import Path
from fractions import Fraction as F
sys.dont_write_bytecode=True
from operators import calculate
from flow_context import PurposeContext,strict_four_quarters,InputIssue
P=Path(__file__).resolve().parent;C=json.loads((P/'batch_contract.json').read_text());checks=[]
def cell(v,state='VALID'):return {'value':F(v)if v is not None else None,'state':state,'refs':()}
now={k:cell(v)for k,v in {'assets':100,'revenue':80,'cor':50,'gp':30,'sgna':20,'depamor':4,'taxexp':2,'ebit':10,'ebitda':14}.items()};old={k:cell(v)for k,v in {'assets':70,'revenue':40,'cor':25,'gp':15,'sgna':10,'depamor':2,'taxexp':1,'ebit':5,'ebitda':7}.items()}
for s in C['sources']:
 n=s['name'];e=s['expression'];h=e['horizon_calendar_months'];field=e['flow'];want=(now[field]['value']-old[field]['value'])/100 if e['scale_current_assets']else F(1)
 got=calculate(n,PurposeContext({24000:now,24000-h:old},24000,'ARY'),60);assert got==want;checks.append({'case':n,'expected':str(want),'actual':str(got),'pass':True})
for name,field,value,prefix in [('sale_gr1','revenue',0,'SOURCE_LAG_'),('sga_gr1','sgna',-1,'SOURCE_LAG_')]:
 lag=dict(old);lag[field]=cell(value)
 try:calculate(name,PurposeContext({24000:now,23988:lag},24000,'ARY'),25);raise AssertionError('oldnonpositiveescaped')
 except InputIssue as e:assert e.code.startswith(prefix);checks.append({'case':name+'_old'+str(value),'pass':True})
for asset,state,prefix in [(0,'VALID','SOURCE_CURRENT_'),(-1,'VALID','HELD_'),(None,'SOURCE_MISSING','HELD_')]:
 n=dict(now);n['assets']=cell(asset,state)
 try:calculate('dp_gr1a',PurposeContext({24000:n,23988:old},24000,'ARY'),25);raise AssertionError('assetescaped')
 except InputIssue as e:assert e.code.startswith(prefix);checks.append({'case':'asset_'+str(asset),'reason':e.code,'pass':True})
for count,h in [(12,12),(36,36)]:
 try:calculate('gp_gr'+('3a'if h==36 else'1a'),PurposeContext({24000:now,24000-h:old},24000,'ARQ'),count);raise AssertionError('countescaped')
 except InputIssue as e:assert e.code.startswith('CACHE_CALENDAR_');checks.append({'case':'calendarcount'+str(count),'pass':True})
for dimension,want in [('ARY',F(15,100)),('ARQ',F(15,100))]:
 assert calculate('gp_gr1a',PurposeContext({24000:now,23988:old},24000,dimension),25)==want;checks.append({'case':'GP_'+dimension+'_branch','pass':True})
months=[24002,24005,24008,24011];labels=dict(zip(months,['2000-Q1','2000-Q2','2000-Q3','2000-Q4']));records={m:{'sgna':cell(i),'depamor':cell(i*2),'assets':cell(100)}for m,i in zip(months,[1,2,3,4])};r,_=strict_four_quarters(records,labels);assert r[months[-1]]['sgna']['value']==10 and r[months[-1]]['depamor']['value']==20 and r[months[-1]]['assets']['value']==100;checks.append({'case':'SGNA_DP_source4Q_balanceunchanged','pass':True})
records[months[1]]['depamor']=cell(None,'REJECTED_FIELD_QUALITY_4');r,_=strict_four_quarters(records,labels);assert r[months[-1]]['depamor']['state']=='REJECTED_FIELD_QUALITY_4';checks.append({'case':'DP_badqualitynotNULLor0','pass':True})
(P/'manual_checks.json').write_text(json.dumps({'status':'PASS','checks':checks,'artificial_only':True},ensure_ascii=False,indent=2)+'\n');print('PASS',len(checks))
