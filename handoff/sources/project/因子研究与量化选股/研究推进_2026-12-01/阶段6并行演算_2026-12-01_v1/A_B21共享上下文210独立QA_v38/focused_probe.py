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
 good=call('JKP153:cash_at',rid='requires_cash');other=call('OSAP:2026.10:GPlag',rid='no_cash_dependency')
 for row in payload['fiscal_facts']:
  row['values'].pop('cashneq');row['quality'].pop('cashneq')
 solo,sr,sl=calc([other]);mixed,mr,ml=calc([good,other])
 result=dict(case='MISSING_PHYSICAL_cashneq_ONLY',GPlag_required=records[other['source_id']]['required_fields'],cash_at_required=records[good['source_id']]['required_fields'],same_payload=True,solo=[asdict(x)for x in solo],mixed=[asdict(x)for x in mixed],solo_loader=len(sl),mixed_loader=len(ml),producer_location='api.py:156..160 union operands projection; per_entity_failures affects every FISCAL155 call of that security',numeric_issue=False,issue='DEPENDENCY_LOCALITY_UNRELATED_FORMULA_REJECTED')
 save('focused_probe_result.json',result)
 assert solo[0].value_status=='FINITE' and mixed[1].value_status=='REJECTED' and mixed[0].value_status=='REJECTED'
 print('CONFIRMED GPlag solo FINITE; mixed with missing-cash cash_at both REJECTED; private0')
main()
