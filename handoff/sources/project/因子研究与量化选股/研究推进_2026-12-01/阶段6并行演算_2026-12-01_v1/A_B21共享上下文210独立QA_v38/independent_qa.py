"""Independent integration checks on public code and new artificial facts only."""
from pathlib import Path
from datetime import date,datetime,timedelta
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
from fractions import Fraction as F
from collections import Counter
from dataclasses import asdict
import importlib.util,sys,os,json,hashlib,copy,calendar,resource,time,traceback
sys.dont_write_bytecode=True
Q=Path(__file__).resolve().parent;P=Q.parent;B=P/'B_已验月窗财报上下文统一接入_v21'
checks=[];findings=[];blocked=[];bindings={};runs=[];literal=[];beg=time.monotonic()
def save(n,x):(Q/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def chk(n,yes,detail=None):
 checks.append(dict(name=n,passed=bool(yes)))
 if not yes:findings.append(dict(check=n,detail=detail))
def pin(p):
 p=Path(p).resolve();z=p.read_bytes();st=p.stat();e=dict(path=str(p),bytes=len(z),sha256=hashlib.sha256(z).hexdigest(),mtime_ns=st.st_mtime_ns);bindings[str(p)]=e;return e

def audit(event,args):
 if event!='open'or not isinstance(args[0],(str,bytes,os.PathLike)):return
 p=Path(args[0]).resolve();mode=str(args[1]);flags=args[2]or 0;write=any(x in mode for x in 'wax+')or bool(flags&(os.O_WRONLY|os.O_RDWR))
 if write and p.is_relative_to(P.parent.parent.parent)and not p.is_relative_to(Q):raise PermissionError('OUTSIDE_QA_WRITE:'+str(p))
 if not write and(p.suffix in ['.parquet','.csv','.npz','.zip','.gz']or any(x in p.name for x in ['raw_results','real_history','full_state.json'])or p.name=='feature_rows.json'):
  blocked.append(str(p));raise PermissionError('PRIVATE_OR_OLD_VALUE_FORBIDDEN:'+str(p))
sys.addaudithook(audit)
def verify(ref):
 e=pin(ref['path']);assert(e['bytes'],e['sha256'])==(ref['bytes'],ref['sha256']),ref['path']
def load(name,p):
 sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m
def dec(v):
 with localcontext()as c:c.prec=80;c.rounding=ROUND_HALF_EVEN;return Decimal(v.numerator)/Decimal(v.denominator)
def main():
 assert pin(B/'CODE_READY.json')['sha256']=='1d938834d60ddff7e711c395370d23627f16980f0004b58f0fd858f5518f2f8d'
 assert pin(B/'delivery_manifest.json')['sha256']=='3825621b177131c8dac01457060cc867cc5d7b84d222eef72e3bdae481b0e2c6'
 for n in ['delivery_manifest.json','input_manifest.json','code_manifest.json']:
  d=json.loads((B/n).read_text())
  for ref in d['files']:verify(ref)
 chk('28_delivery_bindings',len(json.loads((B/'delivery_manifest.json').read_text())['files'])==28)
 api=load('A38_actual_B21_api',B/'api.py');r=api.Registry();records=r.data['records'];mods=api.source_modules(r.data)
 groups={g:{s for s,v in records.items()if v['group']==g}for g in ['MONTH48','FISCAL155','SIGNED7']}
 chk('210_mutually_exclusive_48_155_7',Counter(v['group']for v in records.values())=={'MONTH48':48,'FISCAL155':155,'SIGNED7':7})
 for g in groups:
  d=json.loads(Path(r.data['groups'][g]['specs']['path']).read_text())['records'];chk('exact_component_IDset_'+g,set(d)==groups[g])
 support=json.loads((B/'support_matrix.json').read_text());save('support_shape.json',{'type':type(support).__name__,'keys':list(support)if isinstance(support,dict)else[]})
 # Entire original ID denominator from current fixed registry, not guessed names.
 old=json.loads((P/'B_阶段6统一调用_v20/registry.json').read_text())['records'];chk('original533_retained',len(old)==533 and set(records)<=set(old));outside=sorted(set(old)-set(records));chk('323_not_admitted',len(outside)==323);chk('held6_not_admitted',len(r.data['held_sources'])==6 and not(set(r.data['held_sources'])&set(records)))
 # Construct a different nonconstant artificial panel from scratch.
 fields=sorted({f for x in records.values()for f in x['context_fields']});ids=['ARTIFICIAL:QA_A','ARTIFICIAL:QA_B'];catalog=[]
 for y in range(2009,2021):
  catalog.append(dict(dimension='ARY',reportperiod=f'{y}-12-31',fiscalperiod=f'{y}-FY'))
  for q in range(1,5):
   m=3*q;catalog.append(dict(dimension='ARQ',reportperiod=f'{y}-{m:02d}-{calendar.monthrange(y,m)[1]}',fiscalperiod=f'{y}-Q{q}'))
 identities={s:dict(issuer_id=s+':I',currency='USD',entity_scope='ISSUER')for s in ids};facts=[]
 for j,s in enumerate(ids):
  for c in catalog:
   d=date.fromisoformat(c['reportperiod']);yr=d.year-2008
   vals={f:str(1000+37*k+11*yr**3+(k%5+1)*d.month**2+73*j)for k,f in enumerate(fields)}
   vals['assets']=str(20000+17*yr**2+19*d.month+101*j);vals['assetsc']=str(7000+13*yr**2+11*d.month+71*j);vals['liabilitiesc']=str(2500+7*yr**2+5*d.month+13*j);vals['ncfdiv']=str(-500-yr**2-3*d.month-7*j)
   facts.append(dict(c,security_id=s,issuer_id=identities[s]['issuer_id'],currency='USD',origin='ARTIFICIAL',filing_day=(d+timedelta(days=37)).isoformat(),assumed_available_at=(d+timedelta(days=39)).isoformat()+'T21:00:00Z',actual_published_at=None,actual_available_at=None,values=vals,quality={f:'VALID'for f in fields},locator=s+':'+c['dimension']+':'+c['reportperiod']))
 clocks={}
 for n in range(2009*12,2023*12):
  label=f'{n//12:04d}-{n%12+1:02d}';last=calendar.monthrange(n//12,n%12+1)[1]
  for policy,day in [('MONTH_START',1),('MONTH_END',last)]:clocks[policy,label]=f'{label}-{day:02d}T21:00:00Z'
 fiscal=dict(identities=identities,report_catalog=catalog,field_units={f:dict(api.UNIT)for f in fields},model_clocks=clocks,accounting_basis=dict(api.ACCOUNTING),report_range=['2009-01-01','2020-12-31'])
 monthly=[];daily=[]
 for j,s in enumerate(ids):
  for n in range(1998*12,2021*12):
   label=f'{n//12:04d}-{n%12+1:02d}';nextlabel=f'{(n+1)//12:04d}-{(n+1)%12+1:02d}'
   monthly.append(dict(security_id=s,month=label,origin='ARTIFICIAL',unit='DECIMAL_RETURN',basis='DECIMAL_RETURN',state='VALID',value=float(F((n%17)-7,2000)+F(j,1700)+F(n-1998*12,10000000)),assumed_available_at=nextlabel+'-01T21:00:00Z',published_at=None,actual_available_at=None,locator=s+':M:'+label))
  for y in [2019,2020]:
   for m in range(1,13):
    for day in [3,26]:
     d=date(y,m,day);daily.append(dict(security_id=s,date=d.isoformat(),origin='ARTIFICIAL',unit='USD_PER_SHARE',basis='ALREADY_SPLIT_ADJUSTED_P',state='VALID',value=float(80+3*m+(y-2019)*5+j*7+(day==26)),assumed_available_at=(d+timedelta(days=1)).isoformat()+'T21:00:00Z',published_at=None,actual_available_at=None,locator=s+':P:'+d.isoformat()))
 meta=dict(version=api.VERSION,origin='ARTIFICIAL',monthly=dict(unit='DECIMAL_RETURN',basis='DECIMAL_RETURN',frequency='MONTHLY_CALENDAR',origins={s:'1998-01'for s in ids},range=['1998-01','2020-12']),daily_P=dict(unit='USD_PER_SHARE',basis='ALREADY_SPLIT_ADJUSTED_P',frequency='DAILY_P_OBSERVATIONS',already_adjusted=True,identities=ids,range=['2019-01-01','2020-12-31']),fiscal=fiscal)
 payload=dict(monthly_rows=monthly,high52_rows=daily,fiscal_facts=facts)
 def call(s,sid=ids[0],period='202012',signal='2021-01-04T21:00:00Z',rid=None):return r.call(s,request_id=rid or s+sid+period,security_id=sid,period_id=period,signal_at=signal,**{k:records[s][k]for k in ['source_version','project_version','input_basis','parameters','roles']})
 def calc(calls,m=None,pp=None):
  loads=[];out,rc=api.calculate_supplied(calls,context_meta=m or meta,load_payload=lambda:(loads.append(1)or(pp if pp is not None else payload)));return out,rc,loads
 calls=[call(s,sid,period,signal)for sid in ids for period,signal in [('201912','2020-01-06T21:00:00Z'),('202012','2021-01-04T21:00:00Z')]for s in reversed(records)]
 out,rc,ll=calc(calls);runs.append(dict(kind='210_all_keys',calls=len(calls),loader=len(ll),states=dict(Counter(x.value_status for x in out))))
 chk('840_complete_ordered_keys',[(x.source_id,x.security_id,x.period_id,x.evidence_ref)for x in out]==[(c['source_id'],c['security_id'],c['period_id'],'supplied:'+records[c['source_id']]['route_id']+':'+c['request_id'])for c in calls]);chk('one_loader',len(ll)==1 and rc['payload_loader_calls']==1);chk('no_unexpected_rejection',all(x.value_status!='REJECTED'for x in out),[(x.source_id,x.reason_codes)for x in out if x.value_status=='REJECTED'])
 chk('declared_types_including_NULL',all(x.value_kind==records[x.source_id]['value_kind']and(x.raw_value is None or type(x.raw_value)is(Decimal if x.value_kind=='decimal'else float))for x in out));chk('unscored_artificial_all',all(x.direction is None and x.equivalence_claim=='ARTIFICIAL_SUPPLIED_COMPONENT_ONLY'for x in out));chk('shared_fiscal_selector_2clocks',all(v['asof_selections']==2 for v in rc['fiscal_prepared'].values()));chk('signed_selector_separate_reuse_2clocks',all(v['asof_selections']==2 for v in rc['signed_component_receipt']['prepared'].values()))
 # Integration control calls original accepted components directly, no B conversion oracle.
 fc=mods['FISCAL155'].FiscalContext(facts,identities=identities,report_catalog=catalog,field_units=fiscal['field_units'],model_clocks=clocks);mc=mods['MONTH48'].MonthlyContext(monthly,meta['monthly']['origins']);dc=mods['MONTH48'].DailyPContext(daily)
 signedcalls=[c for c in calls if records[c['source_id']]['group']=='SIGNED7'];directsigned,_=mods['SIGNED7'].calculate_batch([mods['SIGNED7'].request(c['request_id'],c['source_id'],c['security_id'],c['period_id'],c['signal_at'])for c in signedcalls],dict(fiscal,origin='ARTIFICIAL'),lambda:facts);smap={x['request_id']:x for x in directsigned}
 for c,x in zip(calls,out):
  rec=records[c['source_id']]
  if rec['group']=='SIGNED7':v=smap[c['request_id']]
  elif rec['family']=='MONTHLY':v=mc.calculate(c['source_id'],c['security_id'],c['period_id'][:4]+'-'+c['period_id'][4:],c['signal_at'])
  elif rec['family']=='DAILY_P':v=dc.calculate(c['security_id'],c['period_id'][:4]+'-'+c['period_id'][4:],c['signal_at'])
  else:v=fc.calculate(c['source_id'],c['security_id'],c['period_id'],c['signal_at'])
  value=dec(F(v['raw_exact']))if v.get('raw_exact')is not None else v.get('raw_value')
  chk('component_integration:'+c['request_id'],x.raw_value==value and x.value_status==v['state']and x.latest_input_available_at==v.get('latest_input_available_at'))
 def fact(s,dim,rp,f):return F(next(x for x in facts if x['security_id']==s and x['dimension']==dim and x['reportperiod']==rp)['values'][f])
 for sid in ids:
  for year in [2019,2020]:
   a=lambda f,k=0:fact(sid,'ARY',f'{year-1-k}-12-31',f);q=lambda f,k=0:fact(sid,'ARQ',f'{year-k}-06-30',f);fq=lambda f:sum((fact(sid,'ARQ',rp,f)for rp in [f'{year-1}-09-30',f'{year-1}-12-31',f'{year}-03-31',f'{year}-06-30']),F(0))
   expected={'JKP153:cash_at':q('cashneq')/q('assets'),'OSAP:2026.10:GPlag':(a('revenue')-a('cor'))/a('assets',1),'OSAP:2026.10:salecash':a('revenue')/a('cashneq'),'OSAP:2026.10:AssetGrowth':(a('assets')-a('assets',1))/a('assets',1),'JKP153:ebit_sale':fq('ebit')/fq('revenue'),'JKP153:at_gr1':q('assets')/q('assets',1)-1,'JKP153:op_at':(fq('ebitda')+fq('rnd'))/q('assets'),'JKP153:op_atl1':(fq('ebitda')+fq('rnd'))/q('assets',1),'JKP153:opex_at':(fq('cor')+fq('opex'))/q('assets')}
   for s,v in expected.items():
    x=next(x for x in out if x.source_id==s and x.security_id==sid and x.period_id==str(year)+'12');chk('literal:'+s+sid+str(year),x.raw_value==dec(v));literal.append(dict(source=s,security=sid,period=str(year)+'12',expected=str(v),got=str(x.raw_value)))
 # Metadata fail-local and no loader when all denied, including every other source.
 good=call('JKP153:cash_at',rid='GOOD');osap=call('OSAP:2026.10:GPlag',rid='OTHER')
 for s in outside:
  o,z,l=calc([dict(good,source_id=s)]);chk('outside210:'+s,not l and z['all_rejected']and not o)
 for k,bad in [('source_version','OLD'),('project_version','UNKNOWN'),('input_basis','REAL'),('parameters',{'bogus':1}),('roles',{'bogus':[]}),('purpose','single_factor_effectiveness'),('security_id','SHARADAR:123')]:
  o,z,l=calc([dict(good,request_id='BAD',**{k:bad}),good]);chk('local_metadata:'+k,len(l)==1 and [x.value_status for x in o]==['REJECTED','FINITE'])
  o,z,l=calc([dict(good,**{k:bad})]);chk('all_denied_zero_loader:'+k,not l and o[0].value_status=='REJECTED')
 for key,bad in [('period_id','202013'),('signal_at','2021-01-04T21:00:00')]:
  ll=[]
  try:api.calculate_supplied([dict(good,**{key:bad})],context_meta=meta,load_payload=lambda:ll.append(1))
  except ValueError:chk('malformed_preloader:'+key,not ll)
  else:chk('malformed_preloader:'+key,False)
 # Exact required-field vs group-wide context union regression.
 wrong=copy.deepcopy(meta);wrong['fiscal']['field_units']['cashneq']['scale_power10']=6
 o,z,l=calc([osap],wrong);chk('irrelevant_wrong_unit_not_rejected',o[0].value_status=='FINITE')
 o,z,l=calc([good,osap],wrong);chk('needed_wrong_unit_local_only',[x.value_status for x in o]==['REJECTED','FINITE']and len(l)==1)
 missing=copy.deepcopy(meta);missing['fiscal']['field_units'].pop('cashneq');o,z,l=calc([good],missing);chk('needed_missing_unit_no_loader',not l and o[0].value_status=='REJECTED')
 for quality,state in [('CACHE_GAP','HELD'),('HELD_UNKNOWN','HELD'),('SOURCE_MISSING','SOURCE_NULL')]:
  pp=copy.deepcopy(payload)
  for x in pp['fiscal_facts']:x['values']['cashneq']=None;x['quality']['cashneq']=quality
  o,z,l=calc([good],pp=pp);chk('actual_operand_'+quality,o[0].value_status==state and o[0].raw_value is None and o[0].value_kind=='decimal')
 # Physically absent operand must be explicit reject/held, never a fake NULL or0.
 pp=copy.deepcopy(payload)
 for x in pp['fiscal_facts']:x['values'].pop('cashneq');x['quality'].pop('cashneq')
 o,z,l=calc([good,osap],pp=pp);chk('physical_required_absence_not_NULL',[x.value_status for x in o][0]in ['REJECTED','HELD']and o[0].raw_value is None);chk('physical_absence_locality_not_poison_other',o[1].value_status=='FINITE',dict(states=[x.value_status for x in o],reasons=[x.reason_codes for x in o]))
 # Revisions: unknown newer quarter cannot use old valid same-quarter; old dominated annual not poison.
 pp=copy.deepcopy(payload);target=next(x for x in pp['fiscal_facts']if x['security_id']==ids[0]and x['dimension']=='ARQ'and x['reportperiod']=='2020-06-30');rev=copy.deepcopy(target);rev.update(filing_day='2020-11-01',assumed_available_at='2020-11-02T21:00:00Z',locator='QA_NEW_BAD');rev['values']['cashneq']=None;rev['quality']['cashneq']='HELD_UNKNOWN';pp['fiscal_facts'].append(rev)
 o,z,l=calc([good],pp=pp);chk('newer_unknown_no_old_fallback',o[0].value_status=='HELD'and o[0].raw_value is None)
 pp=copy.deepcopy(payload)
 for x in pp['fiscal_facts']:
  if x['security_id']==ids[0]and x['dimension']=='ARY':x['values']['cashneq']=None;x['quality']['cashneq']='HELD_UNKNOWN'
 o,z,l=calc([good],pp=pp);baseval=next(x.raw_value for x in out if x.source_id==good['source_id']and x.security_id==ids[0]and x.period_id=='202012');chk('dominated_old_annual_not_poison_newquarter',o[0].value_status=='FINITE'and o[0].raw_value==baseval)
 sc=call('JKP153:op_at',rid='SIGNED')
 for quality,state in [('SOURCE_MISSING','FINITE'),('HELD_UNKNOWN','HELD')]:
  pp=copy.deepcopy(payload)
  for x in pp['fiscal_facts']:x['values']['rnd']=None;x['quality']['rnd']=quality
  o,z,l=calc([sc],pp=pp);chk('signed7_RD_'+quality,o[0].value_status==state)
 future=copy.deepcopy(meta);future['fiscal']['model_clocks']={k:'2030-01-01T21:00:00Z'for k in fiscal['model_clocks']};o,z,l=calc([good],future);chk('future_model_clock_HELD',o[0].value_status=='HELD')
 # Explicit model/basis/entity and units all fail before loader.
 for name,path,bad in [('currency',('fiscal','identities',ids[0],'currency'),'EUR'),('entity',('fiscal','identities',ids[0],'entity_scope'),'SECURITYCLASS'),('ARTbasis',('fiscal','accounting_basis','ARQ'),'TTM'),('monthlyunit',('monthly','unit'),'PERCENT')]:
  mm=copy.deepcopy(meta);dd=mm
  for k in path[:-1]:dd=dd[k]
  dd[path[-1]]=bad;c=call('OSAP:2026.10:Mom12m')if name=='monthlyunit'else good;o,z,l=calc([c],mm);chk('reject_meta_'+name,not l and o[0].value_status=='REJECTED')
 chk('0_private_reads',not blocked);chk('no_REAL_stage5_or_effects',rc['REAL_body_reads']==0 and rc['real_Stage5_called']is False and rc['effects']==0)
 for path,v in bindings.items():s=Path(path).stat();chk('unchanged:'+path,(s.st_size,s.st_mtime_ns)==(v['bytes'],v['mtime_ns']))
 save('source_partition.json',dict(groups={k:sorted(v)for k,v in groups.items()},outside210=outside,held6=r.data['held_sources']))
 save('literal_answers.json',literal);save('run_summary.json',dict(runs=runs,fiscal_prepared=rc['fiscal_prepared'],signed_prepared=rc['signed_component_receipt']['prepared'],payload_rows=rc['payload_rows'],payload_bytes=rc['payload_bytes'],metadata_bytes=rc['metadata_bytes'],scope='NEW_ARTIFICIAL_INPUT_ONLY'))
try:main()
except BaseException as exc:
 findings.append(dict(kind='QA_RUN_EXCEPTION',error=repr(exc),traceback=traceback.format_exc()));traceback.print_exc()
finally:
 save('checks.json',checks);save('input_bindings.json',list(bindings.values()));save('result.json',dict(status='PASS_PUBLIC_ARTIFICIAL_INTEGRATION'if not findings else'ISSUES',PID=os.getpid(),checks=len(checks),failed_checks=[x for x in checks if not x['passed']],findings=findings,private_open_attempts=blocked,REAL_reads=0,effects=0,seconds=time.monotonic()-beg,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss));print('A38',len(checks),'checks',len(findings),'findings',flush=True)
sys.exit(bool(findings))
