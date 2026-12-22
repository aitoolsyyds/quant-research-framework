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
 b26=P/'B_缺质量标记保留原值局部适配修复_v26'
 assert pin(b26/'delivery_manifest.json')['sha256']=='69404be3e311e5039b410c7f7cd058c5ae83010226ec0a090e45a4ab88f12b19'
 for ref in json.loads((b26/'delivery_manifest.json').read_text())['files']:verify(ref)
 adapter=load('A40_actual_B26',b26/'api.py');api=load('A40_frozen_B21_constants',B/'api.py');r=adapter.Registry210();records=r.data['records']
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
 def execute(cc,pp):
  ll=[];o,rc=adapter.calculate_210_supplied(cc,context_meta=meta,load_payload=lambda:(ll.append(1)or pp));chk('loader_once_'+str(len(runs)),len(ll)==1 and rc['payload_loader_calls']==1);return o,rc
 def canonical(x):
  def safe(v):
   if isinstance(v,dict):
    if all(type(k)is str for k in v):return {k:safe(a)for k,a in v.items()}
    return {'__typed_key_map__':[[list(k)if isinstance(k,tuple)else k,safe(a)]for k,a in sorted(v.items(),key=lambda e:str(e[0]))]}
   if isinstance(v,(list,tuple)):return [safe(a)for a in v]
   return v
  return json.dumps(safe(x),ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
 def digest(s):return hashlib.sha256(s.encode()).hexdigest()
 cc=[call(s,rid='A40:'+s)for s in ['JKP153:cash_at','OSAP:2026.10:GPlag','JKP153:op_at','JKP153:opex_at']]
 baseline,br=execute(cc,payload);by={x.source_id:x for x in baseline};chk('baseline4_finite_decimal',all(x.value_status=='FINITE'and type(x.raw_value)is Decimal and x.value_kind=='decimal'for x in baseline))
 def literal(f):return sum((F(next(x for x in facts if x['security_id']==ids[0]and x['dimension']=='ARQ'and x['reportperiod']==rp)['values'][f])for rp in ['2019-09-30','2019-12-31','2020-03-31','2020-06-30']),F(0))
 at=F(next(x for x in facts if x['security_id']==ids[0]and x['dimension']=='ARQ'and x['reportperiod']=='2020-06-30')['values']['assets']);RD0=dec(literal('ebitda')/at)
 for field,mode in [('cashneq','quality_missing'),('ebitda','quality_missing'),('rnd','quality_missing'),('rnd','sourceNULL'),('rnd','validZERO'),('rnd','quality_missing_ZERO')]:
  label=field+':'+mode;pp=copy.deepcopy(payload)
  for row in pp['fiscal_facts']:
   if row['security_id']!=ids[0]:continue
   if mode in ['quality_missing','quality_missing_ZERO']:
    row['quality'].pop(field)
    if mode.endswith('_ZERO'):row['values'][field]='0'
   elif mode=='sourceNULL':row['values'][field]=None;row['quality'][field]='SOURCE_MISSING'
   else:row['values'][field]='0';row['quality'][field]='VALID'
  original=copy.deepcopy(pp);o,rc=execute(cc,pp);chk(label+':input_immutable',pp==original)
  expected_unknown={s for s in by if field in records[s]['required_fields']}if mode.startswith('quality_missing')else set()
  for x in o:
   sid=x.source_id
   if sid in expected_unknown:chk(label+':needed_HELD:'+sid,x.value_status=='HELD'and x.raw_value is None and x.value_kind=='decimal',dict(state=x.value_status,reason=x.reason_codes))
   elif sid=='JKP153:op_at'and mode in ['sourceNULL','validZERO']:chk(label+':RD0_literal',x.value_status=='FINITE'and x.raw_value==RD0 and type(x.raw_value)is Decimal)
   else:chk(label+':unrelated_unchanged:'+sid,(x.raw_value,x.value_status,x.latest_input_available_at,x.signal_available_at,x.value_kind,x.unit_basis)==(by[sid].raw_value,by[sid].value_status,by[sid].latest_input_available_at,by[sid].signal_available_at,by[sid].value_kind,by[sid].unit_basis))
  rawhash=digest(canonical(dict(metadata=meta,payload=original)));chk(label+':original_hash',rc['original_artificial_logical_input_sha256']==rawhash)
  prepared=copy.deepcopy(original);changes=rc['physical_absence_normalization'];side_ok=True
  for delta in changes:
   i=delta['payload_physical_index'];f=delta['field'];row=prepared['fiscal_facts'][i];ref=delta.get('original_value_reference')
   side_ok &= bool(delta['missing_quality']and not delta['missing_value']and delta['original_value_present']and delta['prepared_value_quarantined']and delta['quality']=='CACHE_GAP'and delta['reason']=='QUALITY_ABSENT_UNKNOWN_NOT_SOURCE_NULL'and ref==dict(input_hash_field='original_artificial_logical_input_sha256',payload_physical_index=i,field=f)and f in original['fiscal_facts'][i]['values'])
   row['values'][f]=None;row['quality'][f]='CACHE_GAP'
  chk(label+':sidecar_source_value_reference',side_ok and len(changes)==(60 if mode.startswith('quality_missing')else 0))
  prepared_hash=digest(canonical(meta)+'\n'+canonical(prepared));chk(label+':normalized_hash',rc['logical_input_manifest_hash']==prepared_hash and all(x.input_manifest_hash==prepared_hash for x in o))
  runs.append(dict(case=label,states={x.source_id:x.value_status for x in o},rows=[asdict(x)for x in o],original_hash=rawhash,normalized_hash=prepared_hash,normalization_count=len(changes),sample_original_value=original['fiscal_facts'][0]['values'][field],sidecar_example=changes[:1],loader_calls=1))
 chk('0_private_attempts',not blocked)
 for path,v in bindings.items():
  st=Path(path).stat();chk('unchanged:'+path,(st.st_size,st.st_mtime_ns)==(v['bytes'],v['mtime_ns']))
 save('targeted_cases.json',runs)
try:main()
except BaseException as exc:
 findings.append(dict(kind='QA_EXCEPTION',error=repr(exc),traceback=traceback.format_exc()));traceback.print_exc()
finally:
 save('checks.json',checks);save('input_bindings.json',list(bindings.values()));save('result.json',dict(status='PASS_B26_QUALITY_ONLY_PUBLIC_DELTA'if not findings else'ISSUES',PID=os.getpid(),checks=len(checks),failures=findings,private_attempts=blocked,REAL_reads=0,effects=0,old592_1386_840_rerun=False,seconds=time.monotonic()-beg,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss));print('A40',len(checks),'checks',len(findings),'findings',flush=True)
sys.exit(bool(findings))
