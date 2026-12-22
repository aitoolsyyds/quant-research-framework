"""A39 targeted delta; reuses A38 artificial fixture generation only, not its1386 suite."""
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
 b24=P/'B_共享接口缺失与类型隔离修复_v24'
 assert pin(b24/'delivery_manifest.json')['sha256']=='6ac8c0132451eec78aa6710d9df8d41b1920fa48a26ab36e1cac6b01d0173b47'
 for ref in json.loads((b24/'delivery_manifest.json').read_text())['files']:verify(ref)
 m=load('A39_actual_B24_api',b24/'api.py');source_fixture_hash=pin(P/'A_B21共享上下文210独立QA_v38/independent_qa.py')
 def calc24(cc,pp):
  loads=[];o,rr=m.calculate_210_supplied(cc,context_meta=meta,load_payload=lambda:(loads.append(1)or pp));chk('loader_once_'+str(len(runs)),len(loads)==1 and rr['payload_loader_calls']==1);return o,rr
 cc=[call(s,rid='A39:'+s)for s in ['JKP153:cash_at','OSAP:2026.10:GPlag','JKP153:op_at','JKP153:opex_at']]
 baseline,br=calc24(cc,payload);by={x.source_id:x for x in baseline};chk('4baseline_finite_decimal',all(x.value_status=='FINITE'and type(x.raw_value)is Decimal and x.value_kind=='decimal'for x in baseline))
 def canon(x):
  def safe(v):
   if isinstance(v,dict):
    if all(type(k)is str for k in v):return {k:safe(a)for k,a in v.items()}
    return {'__typed_key_map__':[[list(k)if isinstance(k,tuple)else k,safe(a)]for k,a in sorted(v.items(),key=lambda e:str(e[0]))]}
   if isinstance(v,(list,tuple)):return [safe(a)for a in v]
   return v
  return json.dumps(safe(x),ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
 def h(s):return hashlib.sha256(s.encode()).hexdigest()
 def fact(s,dim,rp,f):return F(next(x for x in facts if x['security_id']==s and x['dimension']==dim and x['reportperiod']==rp)['values'][f])
 cases=[('cashneq_both','cashneq','both'),('ebitda_both','ebitda','both'),('rnd_both','rnd','both'),('cashneq_quality_only','cashneq','quality'),('ebitda_quality_only','ebitda','quality'),('rnd_quality_only','rnd','quality'),('rnd_source_missing','rnd','sourceNULL')]
 for name,field,kind in cases:
  pp=copy.deepcopy(payload)
  for x in pp['fiscal_facts']:
   if x['security_id']!=ids[0]:continue
   if kind=='both':x['values'].pop(field);x['quality'].pop(field)
   elif kind=='quality':x['quality'].pop(field)
   else:x['values'][field]=None;x['quality'][field]='SOURCE_MISSING'
  original=copy.deepcopy(pp);o,rr=calc24(cc,pp);chk(name+':input_not_mutated',pp==original)
  per={x.source_id:x for x in o};expectedheld={s for s in by if field in records[s]['required_fields']}if kind!='sourceNULL'else set()
  if kind=='sourceNULL':
   chk(name+':legal_RD0',per['JKP153:op_at'].value_status=='FINITE')
   # Original source missing RD is the sole allowed0 branch; no other formula changed.
   four=sum((fact(ids[0],'ARQ',rp,'ebitda')for rp in ['2019-09-30','2019-12-31','2020-03-31','2020-06-30']),F(0));answer=four/fact(ids[0],'ARQ','2020-06-30','assets');chk(name+':literal_RD0_Fraction',per['JKP153:op_at'].raw_value==dec(answer))
  for s,x in per.items():
   if s in expectedheld:chk(name+':actual_dependency_HELD:'+s,x.value_status=='HELD'and x.raw_value is None and x.value_kind=='decimal',dict(state=x.value_status,reason=x.reason_codes))
   elif s!='JKP153:op_at'or kind!='sourceNULL':chk(name+':unaffected_same_value_state_clock:'+s,(x.raw_value,x.value_status,x.latest_input_available_at)==(by[s].raw_value,by[s].value_status,by[s].latest_input_available_at),dict(state=x.value_status,reason=x.reason_codes))
  chk(name+':original_logical_hash',rr['original_artificial_logical_input_sha256']==h(canon(dict(metadata=meta,payload=original))))
  # Reconstruct producer-declared preparation solely from input and sidecar, no normalize helper.
  normalized=copy.deepcopy(original)
  for delta in rr['physical_absence_normalization']:
   row=normalized['fiscal_facts'][delta['payload_physical_index']];f=delta['field'];chk(name+':sidecar_actual_missing',delta['missing_value']==(f not in row['values'])and delta['missing_quality']==(f not in row['quality']))
   if delta['missing_value']:row['values'][f]=None
   row['quality'][f]=delta['quality']
  chk(name+':normalized_hash',rr['logical_input_manifest_hash']==h(canon(meta)+'\n'+canon(normalized))and all(x.input_manifest_hash==rr['logical_input_manifest_hash']for x in o))
  if kind!='sourceNULL':chk(name+':sidecar_120facts',len(rr['physical_absence_normalization'])==60)
  runs.append(dict(case=name,outputs=[asdict(x)for x in o],loader_calls=rr['payload_loader_calls'],original_hash=rr['original_artificial_logical_input_sha256'],normalized_hash=rr['logical_input_manifest_hash'],normalization_count=len(rr['physical_absence_normalization']),example_sidecar=rr['physical_absence_normalization'][:1]))
 save('targeted_cases.json',runs);save('fixture_reuse.json',dict(source=source_fixture_hash,reuse='A38 fixture generation prefix only; no840baseline or1386suite re-executed',B24=pin(b24/'api.py')))
 chk('0_REAL_or_old_values',not blocked)
 for path,v in bindings.items():
  st=Path(path).stat();chk('unchanged:'+path,(st.st_size,st.st_mtime_ns)==(v['bytes'],v['mtime_ns']))
try:main()
except BaseException as exc:
 findings.append(dict(kind='QA_EXCEPTION',error=repr(exc),traceback=traceback.format_exc()));traceback.print_exc()
finally:
 save('checks.json',checks);save('input_bindings.json',list(bindings.values()));save('result.json',dict(status='PASS_TARGETED_PUBLIC_DELTA'if not findings else'ISSUES',PID=os.getpid(),checks=len(checks),failed_checks=[x for x in checks if not x['passed']],findings=findings,REAL_reads=0,private_attempts=blocked,old1386_rerun=False,seconds=time.monotonic()-beg,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss));print('A39',len(checks),'checks',len(findings),'findings',flush=True)
sys.exit(bool(findings))
