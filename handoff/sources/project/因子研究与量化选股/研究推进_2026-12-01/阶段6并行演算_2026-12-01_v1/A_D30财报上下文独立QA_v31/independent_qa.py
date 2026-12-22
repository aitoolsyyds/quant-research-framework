from pathlib import Path
from fractions import Fraction as F
from collections import Counter
from datetime import date,timedelta
import copy,json,hashlib,importlib.util,sys,time,resource,os,calendar,traceback
sys.dont_write_bytecode=True
A=Path(__file__).resolve().parent;D=A.parent/'D_财报155共享上下文适配_v30';OUT=A/'independent_artificial';OUT.mkdir(exist_ok=True)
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
 sid='ARTIFICIAL:QA_BLUE';sig='2021-01-04T22:00:00Z';old=data[sid,'ARY','2019-12-31'];q=data[sid,'ARQ','2020-06-30']
 # Literal asof selection independent from arithmetic target.
 revised=copy.deepcopy(old);revised.update(filing_day='2020-11-02',assumed_available_at='2020-11-04T19:00:00Z',locator='QA:LATEST_REJECTED');revised['quality']['cashneq']='REJECTED_QUALITY';revised['values']['cashneq']=None
 changed=mod.FiscalContext(facts+[revised],**kw);selected=changed.asof(sid,sig)['ARY','2019-12-31'];check('latest rejected chosen not old good',selected['locator']=='QA:LATEST_REJECTED');check('future rejected not applied early',changed.asof(sid,'2020-10-01T22:00:00Z')['ARY','2019-12-31']['locator']==old['locator'])
 out=changed.calculate('JKP153:cash_at',sid,'202012',sig);check('declared conservative policy holds rejected branch',out['state']=='HELD')
 expected=F(q['values']['cashneq'])/F(q['values']['assets'])
 issues.append(dict(id='A31-POLICY-UNUSED-OLDER-BRANCH-HOLD',source_id='JKP153:cash_at',producer_location='fiscal_context.py:_jkp after mod.merge',classification='DECLARED_CONSERVATIVE_PROFILE_DIFFERENCE_REQUIRES_CONTROLLER_ADOPTION_NOT_BLIND_SOURCE_EQUIVALENCE',evidence='newer valid ARQ2020-06-30 wins merge whether older ARY2019-12-31 value is NULL or finite; D30 blanket anyHELD overrides independently decisive branch',source_priority_expected=str(expected),D30_state=out['state'],D30_reason=out['reason'],details=out['details']))
 # Missing quarter remains unknown, not omitted from four-quarter sum.
 gap=[r for r in facts if not(r['security_id']==sid and r['dimension']=='ARQ' and r['reportperiod']=='2019-12-31')];gc=mod.FiscalContext(gap,**kw);gr=gc.calculate('JKP153:ebit_sale',sid,'202012',sig);check('strict4Q missing quarter HELD',gr['state']=='HELD')
 # Genuine NULL can legally use annual counterpart; not confused with cache gap.
 nullable=copy.deepcopy(q);nullable['values']['cashneq']=None;nullable['quality']['cashneq']='SOURCE_MISSING';nr=[r for r in facts if r is not q]+[nullable];no=mod.FiscalContext(nr,**kw).calculate('JKP153:cash_at',sid,'202012',sig);check('explicit sourceNULL quarter permits annual',no['state']=='FINITE' and F(no['raw_exact'])==F(old['values']['cashneq'])/F(old['values']['assets']))
 conflict=copy.deepcopy(revised);conflict['locator']='QA:SAME_CLOCK_CONFLICT';cc=mod.FiscalContext(facts+[revised,conflict],**kw);check('same clock conflict tombstone',cc.asof(sid,sig)['ARY','2019-12-31']['quality']['cashneq']=='HELD_UNKNOWN')
 for field,new,fragment in [('currency','EUR','CROSS_ENTITY_OR_CURRENCY'),('issuer_id','ARTIFICIAL:OTHER','CROSS_ENTITY_OR_CURRENCY'),('actual_published_at','2020-01-01T00:00:00Z','ARTIFICIAL_ASSUMED_NOT_ACTUAL')]:
  bad=copy.deepcopy(facts);bad[0][field]=new;expect_error('reject '+field,lambda:mod.FiscalContext(bad,**kw),fragment)
 for tag in ['ART','MRY']:
  bad=copy.deepcopy(kw);bad['report_catalog'][0]['dimension']=tag;expect_error('reject dimension '+tag,lambda:mod.FiscalContext(facts,**bad),'ARY_ARQ_ONLY')
 for key,val in [('scale_power10',6),('currency','UNKNOWN'),('entity_scope','SECURITY_CLASS')]:
  bad=copy.deepcopy(kw);bad['field_units']['assets'][key]=val;expect_error('reject unit '+key,lambda:mod.FiscalContext(facts,**bad),'FIELD_UNIT_SCALE_CURRENCY_ROLE')
 expect_error('naive signal rejected',lambda:ctx.calculate('JKP153:cash_at',sid,'202012','2021-01-04T22:00:00'),'AWARE_CLOCK')
 expect_error('unknown source rejected',lambda:ctx.calculate('JKP153:cop_at',sid,'202012',sig),'EXACT_S06_SOURCE')
 bad=copy.deepcopy(kw);bad['model_clocks']['MONTH_END','2020-10']='2022-01-01T00:00:00Z';future=mod.FiscalContext(facts,**bad).calculate('JKP153:cash_at',sid,'202012',sig);check('future model HELD',future['state']=='HELD' and future['reason']=='REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL')
 # Unknown quarter filing: catalog entry exists but row absent; cannot prove source had no row.
 absent=[r for r in facts if not(r['security_id']==sid and r['dimension']=='ARQ' and r['reportperiod']=='2020-09-30')]
 unknown=mod.FiscalContext(absent,**kw).calculate('OSAP:2026.10:rd_sale_q',sid,'202012',sig)
 issues.append(dict(id='A31-QUARTER-FILING-UNKNOWN-GAP',source_id='OSAP:2026.10:rd_sale_q',producer_location='fiscal_context.py:_osap row is None: continue; QuarterPanel.read/require_row',classification='REVIEW_STATE_SEMANTICS',input='declared ARQ2020-09-30 catalog row has no physical fact/filing; earlier ARQ expires beforetarget202012',observed=unknown,expected_scope_note='If absence denotes cache gap/unknown filing, preserve HELD rather than claiming genuine source NULL; producer cannot infer no publication from absent cache. Actual asof-unpublished/sourceabsence needs explicit input state distinction.'))
 # Fiscal lag uses exact calendar month rather than previous row.
 short=[r for r in facts if not(r['dimension']=='ARQ' and r['reportperiod']=='2019-06-30')];skw=copy.deepcopy(kw);skw['report_catalog']=[x for x in skw['report_catalog'] if not(x['dimension']=='ARQ' and x['reportperiod']=='2019-06-30')];lag=mod.FiscalContext(short,**skw).calculate('JKP153:at_gr1',sid,'202012',sig);check('exact12 lag absent HELD not previousrow',lag['state']=='HELD')
 # Event maximum can be derived directly from used references.
 for out in results:
  refs=[mod.aware(v[k])for v in out['used']for k in ['native_assumed_available_at','model_anchor_next_session_close'] if v.get(k)]
  check('reported max matches references '+out['source_id']+out['security_id']+out['period_id'],out['latest_input_available_at']==(max(refs).isoformat() if refs else None))
 save('own_fixture.json',dict(facts=facts,kwargs={'identities':kw['identities'],'report_catalog':kw['report_catalog'],'field_units':kw['field_units'],'model_clocks':[{ 'policy':k[0],'month':k[1],'at':v}for k,v in kw['model_clocks'].items()]}));save('own_calls.json',results);save('independent_fraction_answers.json',lit);save('findings.json',issues);save('checks.json',checks)
 result=dict(status='PUBLIC_ARTIFICIAL_REPLAY_PASS_WITH_SCOPE_FINDINGS',checks=len(checks),source_ids=len({r['source_id']for r in results}),calls=len(results),states=dict(Counter(r['state']for r in results)),independent_fraction_answers=len(lit),findings=len(issues),seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,PID=os.getpid(),actual_exit=0,REAL_reads=0,effects=0)
 save('result.json',result);print(json.dumps(result))
if __name__=='__main__':
 try:run()
 except Exception:save('failure.json',dict(traceback=traceback.format_exc(),PID=os.getpid()));raise
