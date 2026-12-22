from pathlib import Path
from fractions import Fraction as F
from collections import Counter
from datetime import date,timedelta
import copy,json,hashlib,importlib.util,sys,time,resource,os,calendar,traceback
sys.dont_write_bytecode=True
A=Path(__file__).resolve().parent;D=A.parent/'D_财报155上下文缺失与合并修复_v31';OUT=A/'independent_artificial';OUT.mkdir(exist_ok=True)
def save(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
# Pinned public module only. Never import producer test/answers.
bind=json.loads((A/'producer_binding.json').read_text());pins={e['path']:e for e in bind['bindings']}
for name in ['fiscal_context.py','specs.json','input_manifest.json']:
 p=D/name;b=p.read_bytes();assert hashlib.sha256(b).hexdigest()==pins[str(p)]['sha256']
spec=importlib.util.spec_from_file_location('A31_target_public_context',D/'fiscal_context.py');mod=importlib.util.module_from_spec(spec);sys.modules[spec.name]=mod;spec.loader.exec_module(mod)
checks=[];cases=[];issues=[]
def check(name,condition,details=None):
 if not condition:raise AssertionError((name,details))
 checks.append(dict(name=name,details=details))
def expect_error(name,fn,fragment):
 try:fn()
 except ValueError as exc:check(name,fragment in str(exc),str(exc));return
 raise AssertionError(name+' unexpectedly allowed')
def ownfixture():
 fields=sorted({f for r in mod.SPEC.values()for f in (r['source_entry']or{}).get('numeric_fields',['assets'])})
 identities={sid:dict(issuer_id=sid+':COMPANY',currency='USD')for sid in ['ARTIFICIAL:QA_BLUE','ARTIFICIAL:QA_GREEN']}
 catalog=[]
 for year in range(2008,2021):
  catalog.append(dict(dimension='ARY',reportperiod=f'{year}-12-31',fiscalperiod=f'{year}-FY'))
  for q,month,day in [(1,3,31),(2,6,30),(3,9,30),(4,12,31)]:catalog.append(dict(dimension='ARQ',reportperiod=f'{year}-{month:02d}-{day}',fiscalperiod=f'{year}-Q{q}'))
 bases={'assets':20000,'assetsc':7000,'liabilities':10000,'liabilitiesc':3500,'cashneq':1500,'revenue':4000,'cor':2200,'gp':800,'inventory':300,'receivables':430,'payables':270,'ncfcommon':140,'ncfdebt':70,'ncfdiv':-80,'ebit':1100,'ebitda':1500,'ebt':850,'taxexp':220,'intexp':150,'ppnenet':6500,'rnd':100}
 facts=[]
 for e,(sid,identity) in enumerate(identities.items()):
  for item in catalog:
   end=date.fromisoformat(item['reportperiod']);filing=end+timedelta(days=33)
   delta=17*(end.year-2008)**2+11*end.month+e*67
   values={f:str((bases.get(f,500+19*k)+delta)*(1 if f!='ncfdiv' else -1)) for k,f in enumerate(fields)}
   # Deliberately nonconstant, independent construction, not producer fixture coefficients.
   facts.append(dict(item,security_id=sid,issuer_id=identity['issuer_id'],currency='USD',origin='ARTIFICIAL',filing_day=str(filing),assumed_available_at=str(filing+timedelta(days=2))+'T19:00:00Z',actual_published_at=None,actual_available_at=None,values=values,quality={f:'VALID'for f in fields},locator=f'QA:{sid}:{item["dimension"]}:{item["reportperiod"]}'))
 clocks={}
 for year in range(2008,2024):
  for month in range(1,13):
   label=f'{year}-{month:02d}'
   clocks['MONTH_START',label]=label+'-01T22:00:00Z'
   clocks['MONTH_END',label]=label+f'-{calendar.monthrange(year,month)[1]:02d}T22:00:00Z'
 units={f:dict(unit='USD_NATIVE_ISSUER',scale_power10=0,currency='USD',entity_scope='ISSUER')for f in fields}
 return facts,dict(identities=identities,report_catalog=catalog,field_units=units,model_clocks=clocks)
def run():
 start=time.monotonic();facts,kw=ownfixture();ctx=mod.FiscalContext(facts,**kw);results=[];lit=[]
 # Independent answer indexing: literal dates chosen from documented +4/+6 policies.
 data={(r['security_id'],r['dimension'],r['reportperiod']):r for r in facts}
 for sid in kw['identities']:
  for year,signal in [(2019,'2020-01-06T22:00:00Z'),(2020,'2021-01-04T22:00:00Z')]:
   period=str(year)+'12'
   for source in mod.SPEC:
    out=ctx.calculate(source,sid,period,signal);results.append(out);check('unique returned source/version/key '+source+sid+period,out['source_id']==source and out['source_version']==mod.SPEC[source]['source_version'] and out['period_id']==period and out['security_id']==sid)
    if out['latest_input_available_at']:check('maxdependency before signal '+source+sid+period,mod.aware(out['latest_input_available_at'])<=mod.aware(signal))
   def value(dim,rp,f):return F(data[sid,dim,rp]['values'][f])
   def annual(f,k=0):return value('ARY',f'{year-1-k}-12-31',f)
   def quarter(f,k=0):return value('ARQ',f'{year-k}-06-30',f)
   def total(f):return sum([value('ARQ',rp,f)for rp in [f'{year-1}-09-30',f'{year-1}-12-31',f'{year}-03-31',f'{year}-06-30']],F(0))
   answers={'JKP153:cash_at':quarter('cashneq')/quarter('assets'),'JKP-EXT251:cash_lt':quarter('cashneq')/quarter('liabilities'),'JKP-EXT251:inv_act':quarter('inventory')/quarter('assetsc'),'JKP-EXT251:ca_cl':quarter('assetsc')/quarter('liabilitiesc'),'JKP153:ebit_sale':total('ebit')/total('revenue'),'JKP153:netis_at':(total('ncfcommon')+total('ncfdebt'))/quarter('assets'),'JKP-EXT251:eqnpo_at':(-total('ncfdiv')-total('ncfcommon'))/quarter('assets'),'JKP153:at_gr1':quarter('assets')/quarter('assets',1)-1,'JKP-EXT251:at_gr3':quarter('assets')/quarter('assets',3)-1,'JKP-EXT251:ca_gr1':quarter('assetsc')/quarter('assetsc',1)-1,'OSAP:2026.10:GPlag':(annual('revenue')-annual('cor'))/annual('assets',1),'OSAP:2026.10:salecash':annual('revenue')/annual('cashneq'),'OSAP:2026.10:AssetGrowth':annual('assets')/annual('assets',1)-1,'OSAP:2026.10:CapTurnover':annual('revenue',1)/annual('assets',2)}
   for source,expected in answers.items():
    got=ctx.calculate(source,sid,period,signal);check('independent Fraction '+source+sid+period,got['state']=='FINITE' and F(got['raw_exact'])==expected,dict(expected=str(expected),actual=got['raw_exact']));lit.append(dict(source_id=source,security_id=sid,period=period,expected=str(expected),actual=got['raw_exact']))
 sid='ARTIFICIAL:QA_BLUE';sig='2021-01-04T22:00:00Z';old=data[sid,'ARY','2019-12-31'];q=data[sid,'ARQ','2020-06-30'];reg=[]
 def outcome(name,r,expected_state,expected_value=None,required=None,excluded_locator=None):
  check(name+' state',r['state']==expected_state)
  if expected_value is not None:check(name+' exact',F(r['raw_exact'])==expected_value)
  if required is not None:check(name+' required branches',set(r['details']['required_branches'])==set(required))
  if excluded_locator:check(name+' unneeded ref absent',all(ref['source_ref']['locator']!=excluded_locator for ref in r['used']))
  clocks=[mod.aware(ref[k])for ref in r['used']for k in ['native_assumed_available_at','model_anchor_next_session_close']if ref.get(k)]
  check(name+' maxclock',r['latest_input_available_at']==(max(clocks).isoformat()if clocks else None));reg.append(dict(case=name,result=r,expected_state=expected_state,expected_exact=str(expected_value)if expected_value is not None else None))
 revised=copy.deepcopy(old);revised.update(filing_day='2020-11-02',assumed_available_at='2020-11-04T19:00:00Z',locator='QA:LATEST_REJECTED');revised['values']['cashneq']=None;revised['quality']['cashneq']='REJECTED_QUALITY';c=mod.FiscalContext(facts+[revised],**kw)
 check('latest invalid selected nooldfallback',c.asof(sid,sig)['ARY','2019-12-31']['locator']=='QA:LATEST_REJECTED')
 outcome('original older annual invalid dominated',c.calculate('JKP153:cash_at',sid,'202012',sig),'FINITE',F(q['values']['cashneq'])/F(q['values']['assets']),['ARQ'],'QA:LATEST_REJECTED')
 check('dominated annual diagnostic preserved',reg[-1]['result']['details']['branches']['ARY']['state']=='HELD')
 missing=[r for r in facts if not(r['security_id']==sid and r['dimension']=='ARQ'and r['reportperiod']=='2020-09-30')];c=mod.FiscalContext(missing,**kw)
 outcome('original GPlag_q required gap',c.calculate('OSAP:2026.10:GPlag_q',sid,'202012',sig),'HELD')
 outcome('original rd_sale_q lag12 required gap',c.calculate('OSAP:2026.10:rd_sale_q',sid,'202112','2022-01-04T22:00:00Z'),'HELD')
 # No fabricated native or model clock is asserted for unknown proxy cells.
 for rr in reg[-2:]:
  uncertain=[ref for ref in rr['result']['used']if ref.get('uncertainty')=='NO_ASOF_FACT_OR_FILING_DAY'];check(rr['case']+' unresolved interval proof',bool(uncertain) and all(x['native_assumed_available_at'] is None and x['model_anchor_next_session_close'] is None for x in uncertain))
 remote=[r for r in facts if not(r['security_id']==sid and r['dimension']=='ARQ'and r['reportperiod']=='2012-03-31')];base=ctx.calculate('OSAP:2026.10:GPlag_q',sid,'202012',sig);r=mod.FiscalContext(remote,**kw).calculate('OSAP:2026.10:GPlag_q',sid,'202012',sig)
 outcome('irrelevant old absent quarter not globalhold',r,'FINITE',F(base['raw_exact']))
 unknown=copy.deepcopy(q);unknown['values']['cashneq']=None;unknown['quality']['cashneq']='HELD_UNKNOWN';c=mod.FiscalContext([r for r in facts if r is not q]+[unknown],**kw)
 outcome('potentially preferred newerquarter unknown staysHELD',c.calculate('JKP153:cash_at',sid,'202012',sig),'HELD',required=['ARQ'])
 # Restrict declared Q catalog to an older active September2019 quarter; annual2019 is newer.
 k=copy.deepcopy(kw);k['report_catalog']=[x for x in k['report_catalog']if x['dimension']=='ARY'or x['reportperiod']<='2019-09-30'];reduced=[r for r in facts if r['dimension']=='ARY'or r['reportperiod']<='2019-09-30'];qo=next(r for r in reduced if r['security_id']==sid and r['dimension']=='ARQ'and r['reportperiod']=='2019-09-30');bad=copy.deepcopy(qo);bad['quality']['cashneq']='HELD_UNKNOWN';bad['values']['cashneq']=None;bad['locator']='QA:DOMINATED_OLD_Q';c=mod.FiscalContext([r for r in reduced if r is not qo]+[bad],**k)
 outcome('newerannual dominates olderunknownquarter',c.calculate('JKP153:cash_at',sid,'202012',sig),'FINITE',F(old['values']['cashneq'])/F(old['values']['assets']),['ARY'],'QA:DOMINATED_OLD_Q')
 # Even a future model clock in an already dominated branch must not pollute top-level clock.
 kf=copy.deepcopy(k);kf['model_clocks']['MONTH_END','2020-01']='2022-01-01T22:00:00Z';c=mod.FiscalContext(reduced,**kf);r=c.calculate('JKP153:cash_at',sid,'202012',sig)
 outcome('dominated olderQ futureclock excluded',r,'FINITE',F(old['values']['cashneq'])/F(old['values']['assets']),['ARY']);check('futureclock diagnosis retained',r['details']['branches']['ARQ']['state']=='HELD')
 bad=copy.deepcopy(old);bad['quality']['cashneq']='HELD_UNKNOWN';bad['values']['cashneq']=None;c=mod.FiscalContext([r for r in reduced if r is not old]+[bad],**k)
 outcome('newerannual unknown cannotfall toolderquarter',c.calculate('JKP153:cash_at',sid,'202012',sig),'HELD',required=['ARY'])
 nullq=copy.deepcopy(q);nullq['quality']['cashneq']='SOURCE_MISSING';nullq['values']['cashneq']=None;c=mod.FiscalContext([r for r in facts if r is not q]+[nullq],**kw)
 outcome('newerquarter provedNULL annualfallback retainsbothproofs',c.calculate('JKP153:cash_at',sid,'202012',sig),'FINITE',F(old['values']['cashneq'])/F(old['values']['assets']),['ARY','ARQ'])
 badat=copy.deepcopy(old);badat['quality']['assets']='HELD_UNKNOWN';badat['values']['assets']=None;c=mod.FiscalContext([r for r in facts if r is not old]+[badat],**kw)
 lagq=data[sid,'ARQ','2019-06-30'];outcome('assetgrowth dominated olderannualunknown',c.calculate('JKP153:at_gr1',sid,'202012',sig),'FINITE',F(q['values']['assets'])/F(lagq['values']['assets'])-1,['ARQ'])
 # Latest decisive rejectedquarter never falls back to older goodquarter.
 rejected=copy.deepcopy(q);rejected.update(filing_day='2020-12-01',assumed_available_at='2020-12-03T19:00:00Z',locator='QA:REVISED_BAD_Q');rejected['values']['cashneq']=None;rejected['quality']['cashneq']='REJECTED_NONRELIANCE';c=mod.FiscalContext(facts+[rejected],**kw)
 outcome('decisive latestQ nonreliance no oldgoodfallback',c.calculate('JKP153:cash_at',sid,'202012',sig),'HELD',required=['ARQ'])
 save('own_fixture.json',dict(facts=facts,kwargs={'identities':kw['identities'],'report_catalog':kw['report_catalog'],'field_units':kw['field_units'],'model_clocks':[{'policy':k[0],'month':k[1],'at':v}for k,v in kw['model_clocks'].items()]}));save('own_calls.json',results);save('independent_fraction_answers.json',lit);save('regression_cases.json',reg);save('checks.json',checks)
 out=dict(status='PASS_INDEPENDENT_D31_ARTIFICIAL_REGRESSION',checks=len(checks),source_ids=155,calls=len(results),states=dict(Counter(r['state']for r in results)),independent_fraction_answers=len(lit),regression_cases=len(reg),PID=os.getpid(),seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,exit=0,REAL_reads=0,effects=0);save('result.json',out);print(json.dumps(out))
if __name__=='__main__':
 try:run()
 except Exception:save('failure.json',dict(traceback=traceback.format_exc(),PID=os.getpid()));raise
