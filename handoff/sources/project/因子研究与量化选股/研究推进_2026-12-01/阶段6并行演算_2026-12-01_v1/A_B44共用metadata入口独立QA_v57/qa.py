from pathlib import Path
from types import SimpleNamespace
from copy import deepcopy
from datetime import date,datetime,timedelta,timezone
from fractions import Fraction
import ast,json,hashlib,sys,os,resource,importlib.util
H=Path(__file__).resolve().parent;N=H.parent;B=N/'B_统一入口输出说明接入候选_v44';reads=[];cache={};checks=[];events=[];attempts=[]
def sha(b):return hashlib.sha256(b).hexdigest()
def read(p):
 p=Path(p)
 if p not in cache:
  b=p.read_bytes();cache[p]=b;reads.append(dict(path=str(p),bytes=len(b),sha256=sha(b)))
 return cache[p]
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def ck(ok,n):assert ok,n;checks.append(n)
mraw=read(B/'delivery_manifest.json');assert sha(mraw)=='3ac7a66d50c92234a089729dd7cb5a6bb73169b73be2bb25daa0afaea6f63ee8'
for pin in json.loads(mraw)['files']:
 p=Path(pin.get('path',B/pin.get('relative_path','')));b=read(p);assert(len(b),sha(b))==(pin['bytes'],pin['sha256'])
entryraw=read(B/'entry.py');assert sha(entryraw)=='f3cbcd1348974ee0fe0554f6b3ef15c3c6924fe24b4a081787abebcb5a4a8520'
plan=json.loads(read(N/'B_D46真实供给工厂_v39/active_factory_plan.json'));forbidden={p['path'] for f in plan['families'].values() for p in f['inputs']}
def audit(event,args):
 if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
  p=Path(os.fsdecode(args[0])).resolve()
  if str(p) in forbidden or p.name in ['dependency_windows.json','effective_outputs.json'] or p.name.endswith('.jsonl.gz'):attempts.append(str(p));raise AssertionError('NO_REAL_OR_OLD_RESULT')
  if p.is_relative_to(N) and not p.is_relative_to(H) and not args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT):
   events.append(dict(path=str(p),logical_bytes=p.stat().st_size if p.exists() else 0))
sys.addaudithook(audit)
entry=SimpleNamespace(__file__=str(B/'entry.py'));exec(compile(entryraw,entry.__file__,'exec'),entry.__dict__)
oldpaths=sys.path[:];sentinels={k:SimpleNamespace(ambient='A57') for k in entry.ALIASES};prior={k:sys.modules.get(k) for k in sentinels};sys.modules.update(sentinels)
api=entry.load();ck(all(sys.modules[k]is v for k,v in sentinels.items()) and sys.path==oldpaths,'load_ambient_isolation')
# Second real API instance shares only immutable verified public buffers, not catalog/modules/dispatcher.
cached_public={Path(p):b for p,b in api.public.items()};cached_public[B/'bindings.json']=read(B/'bindings.json');orig=Path.read_bytes
Path.read_bytes=lambda p:cached_public[p] if p in cached_public else orig(p)
try:api2=entry.load()
finally:Path.read_bytes=orig
ck(api._dispatcher is not api2._dispatcher and api._modules['support'] is not api2._modules['support'],'actual_two_instance_modules_isolated')
before=api2.catalog();api._catalog['records']['OSAP:2026.10:High52']['A57_TEMP']=True;ck(api2.catalog()==before,'instance_catalog_mutation_no_leak');del api._catalog['records']['OSAP:2026.10:High52']['A57_TEMP']
base=json.loads(api.public[str(N/'D_REAL统一计算入口_v46/catalog.json')]);current=api.catalog();changed={s for s in base['records'] if base['records'][s]!=current['records'][s]};ck(changed==set(api.month.sources) and len(changed)==56,'exact56_catalog_changed');ck(sum(base['records'][s]==current['records'][s] for s in base['records'])==471,'other471_exact');d=api.catalog();d['records'].clear();ck(len(api.catalog()['records'])==527,'return_catalog_copy')
# Public fixture construction/adapter boilerplate reused, expected answers independently derived below.
source=ast.parse(read(B/'test_entry.py'));names={'close','month_build','finance_build','run'}
unique=[n for n in source.body if (isinstance(n,ast.FunctionDef) and n.name in names) or 38<=n.lineno<=55 or 80<=n.lineno<=95]
env=dict(Path=Path,deepcopy=deepcopy,date=date,datetime=datetime,timedelta=timedelta,timezone=timezone,Fraction=Fraction,api=api,N=N,T='ARTIFICIAL_SYNTHETIC',SIGNAL='2021-01-04T21:00:00+00:00',sentinels=sentinels,oldpaths=oldpaths,sys=sys,ck=ck)
exec(compile(ast.Module(unique,type_ignores=[]),'<A57 reused public fixture scaffolding only>','exec'),env)
records=env['records']
for row in records:
 day=row['session_date'];i=row['parquet_physical_ordinal']%10000;v=float(130+(i%97)*0.125+i*0.03125)
 if day.year==2020 and day.month==12:v*=0.5
 for f in ['open','close','closeadj','closeunadj']:row[f]=v
 row['high']=v+2;row['low']=v-2;row['volume']=float(2000+7*i)
monthids=['SHARADAR:'+str(p) for p in [107345,108317,108939]];payload=dict(data_origin=env['T'],rows=records)
rows,receipt,scope,requests=env['run']('MONTH56',monthids,payload,env['month_build'],['OSAP:2026.10:High52'])
for row in rows:
 own=[x for x in records if x['security_id']==row['security_id'] and x['session_date'].year==2020];last=max(own,key=lambda x:x['session_date'])['close'];high=max(x['close'] for x in own);expected=float(Fraction.from_float(last)/Fraction.from_float(high))
 ck(row['state']=='FINITE' and row['raw_value']==expected,'independent_nontrivial_High52_ratio');ck(row['unit_basis']=='DIMENSIONLESS_PRICE_RATIO' and row['native_component_project_version']=='OSAP_HIGH52_ALREADY_SPLIT_ADJUSTED_P','High52_metadata_no_value_change')
# Reuse actual fiscal selector but new literal cash/assets values, no REAL data.
fp=env['finance_payload']
for cell in fp['selected']:
 if cell['field']=='assets':cell['value']='137'
 if cell['field']=='cashneq':cell['value']='17'
fr,freceipt,_,_=env['run']('FISCAL162',[env['sid']],fp,env['finance_build'],['JKP153:cash_at'])
ck(fr[0]['state']=='FINITE' and type(fr[0]['raw_value']) is Fraction and fr[0]['raw_value']==Fraction(17,137),'cash_actual_component_independent_fraction');ck(fr[0]['unit_basis']=='DIMENSIONLESS_REPORTED_PERIOD_NATIVE_RATIO','cash_declared_unit')
# Actual entry handles internal rejections before prepare, without unit-boundary rescue.
class Never:
 def __getattr__(self,k):raise AssertionError('NO_PREPARE_FOR_BAD_REQUEST')
bad=deepcopy(requests[0]);bad['project_version']='OSAP_HIGH52_ALREADY_SPLIT_ADJUSTED_P';rr,rec=api.calculate_real([bad],Never(),scope)
ck(rec['component_calls']==0 and all(x['state']=='REJECTED' and x['raw_value'] is None and x['unit_basis']=='BOUND_SOURCE_COMPONENT_UNITS' for x in rr),'internal_rejection_original_path')
# Malicious worker metadata is tested through actual component and original normalize, not direct mock.
def forged(p):
 o=env['month_build'](p);fn=o['runtime'].calculate
 def calc(*a,**kw):x=fn(*a,**kw);x['_d46_metadata_only_rejection']=True;x['project_version']='A57_WRONG';return x
 o['runtime'].calculate=calc;return o
rr,_,_,_=env['run']('MONTH56',monthids,payload,forged,['OSAP:2026.10:High52']);ck(all(x['state']=='REJECTED' and x['raw_value'] is None and any('FORBIDDEN_WORKER_CONTROL_FIELD' in s for s in x['reason_codes']) for x in rr),'worker_flag_no_bypass')
ck(all(sys.modules[k] is v for k,v in sentinels.items()) and sys.path==oldpaths,'after_calls_ambient_restored');ck(not attempts,'REAL_zero_attempts')
for k,v in prior.items():
 if v is None:sys.modules.pop(k,None)
 else:sys.modules[k]=v
logical=sum(x['logical_bytes'] for x in events);rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
save('read_ledger.json',dict(program_read_buffers=reads,observed_project_opens=events,observed_logical_control_bytes=logical,REAL_body_reads=0,old_answer_reads=0,note='conservative full-file charges per open, not OS physical IO; immutable public bootstrap reused for second API'))
save('result.json',dict(status='PASS_FUNCTION_LIMITED_ARTIFICIAL_ENTRY',PID=os.getpid(),actual_exit=0,checks=checks,check_count=len(checks),REAL_body_reads=0,old_answers=0,actual_component_source_calls=3,negative_forged_component_calls=1,RSS_peak_bytes=rss,A57_control_resource='WITHIN32MIB' if logical+sum(x['bytes'] for x in reads)<32*2**20 else 'RESOURCE_ISSUE',A57_control_logical_upper=logical+sum(x['bytes'] for x in reads),B44_resource='ISSUES_RETAINED: known cumulative lowerbound40109712 >32MiB, not retroactive PASS',scope='2 representative actual source routes, typed Fraction/nontrivial float, isolated module/catalog, rejection paths. Reuses prior72 test evidence, not reproof of all527 or REAL.'))
print('A57',os.getpid(),'checks',len(checks),'logical_upper',logical+sum(x['bytes'] for x in reads),'RSS',rss,flush=True)
