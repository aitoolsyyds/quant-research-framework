"""B24 delta QA: only D36 date, version, and ambient-alias counterexamples."""
from pathlib import Path
from copy import deepcopy
from dataclasses import asdict
from fractions import Fraction as F
from contextlib import contextmanager
import json,sys,os,importlib.util,importlib.machinery,types,time,resource,hashlib
sys.dont_write_bytecode=True
R=Path(__file__).resolve().parent;BASE=R.parent;B=BASE/'B_横截面及参考上下文39统一接入_v22';CS=BASE/'C_横截面时钟缓存修复_v38';C36=BASE/'C_横截面34共享上下文_v36';RF=BASE/'C_参考日期RF五项共享上下文_v37';PROJECT=R.parents[3]
reads=set();writes=set()
def audit(event,args):
 if event!='open'or not isinstance(args[0],(str,bytes,os.PathLike)):return
 p=Path(os.fsdecode(args[0])).resolve();write=bool(args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT))
 if not p.is_relative_to(PROJECT)or p.is_relative_to(PROJECT/'.venv-qlib'):return
 if write:
  if not p.is_relative_to(R):raise RuntimeError('WRITE_OUTSIDE_D37:'+str(p))
  writes.add(str(p));return
 if p.suffix in ('.parquet','.npz','.csv','.gz','.zip','.tar')or any(s in p.name for s in ('raw_values','feature_rows','full_state.json','target_evidence','calculation_evidence')):raise RuntimeError('PRIVATE_OR_OLD_VALUE_BODY_FORBIDDEN:'+str(p))
 if p.suffix not in ('.py','.json','.pyc','.so','.txt','.md'):raise RuntimeError('NON_PUBLIC_PROJECT_FILE:'+str(p))
 reads.add(str(p))
original=importlib.machinery.SourceFileLoader.get_code
def source_only(loader,name):
 p=Path(loader.path).resolve()
 if p.suffix=='.py'and p.is_relative_to(PROJECT)and not p.is_relative_to(PROJECT/'.venv-qlib'):return loader.source_to_code(loader.get_data(loader.path),loader.path)
 return original(loader,name)
importlib.machinery.SourceFileLoader.get_code=source_only;sys.addaudithook(audit)
@contextmanager
def clean_scope():
 names=['api','context','component','artificial_fixtures','fixtures'];old={n:sys.modules.pop(n,None)for n in names};path=sys.path[:]
 try:yield
 finally:
  sys.path[:]=path
  for n,v in old.items():
   if v is None:sys.modules.pop(n,None)
   else:sys.modules[n]=v

def load(name,path):
 sp=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m

NEW=BASE/'B_共享接口缺失与类型隔离修复_v24'
api=load('D37_B24',NEW/'api.py');oldapi=load('D37_B22',B/'api.py')
with clean_scope():
 sys.path.insert(0,str(C36));fixture=load('D37_cs_fixture',C36/'artificial_fixtures.py');daily=fixture.fixture(nids=5,nperiods=260);monthly=fixture.fixture('monthly',20,40);cs=load('D37_C38',CS/'component.py')
with clean_scope():
 rfcomp=load('D37_C37',RF/'component.py');sys.modules['component']=rfcomp;rffixture=load('D37_rf_fixture',RF/'fixtures.py');rf=rffixture.fixture()
packet=dict(CS_DAILY=daily,CS_MONTHLY=monthly,RF_DAILY=rf)
checks=[];runs=[]
def check(name,ok):
 if not ok:raise AssertionError(name)
 checks.append(name)
def invoke(module,qs,ambient=False):
 fam={q['dto_family']for q in qs};pack={k:packet[k]for k in fam};headers={k:dict(origin='ARTIFICIAL',frequency='monthly'if k=='CS_MONTHLY'else'daily')for k in fam};counter=[];aliases=['context','component','api','artificial_fixtures','fixtures'];saved={k:sys.modules.get(k)for k in aliases};sentinels={};path=sys.path[:]
 if ambient:
  for k in aliases:
   z=types.ModuleType(k);z.__file__='ARTIFICIAL_UNRELATED_'+k+'.py';sentinels[k]=z;sys.modules[k]=z
  class AmbientContext:
   def __init__(self,*a,**kw):raise RuntimeError('AMBIENT_CONTEXT_USED_IN_PINNED_CS')
  sentinels['context'].Context=AmbientContext;sentinels['context'].clock=cs.clock
 try:
  fn=module.calculate_39_supplied if module is api else module.calculate_supplied
  rows,receipt=fn(qs,context_headers=headers,load_payload=lambda:(counter.append(1)or pack))
  check('single loader '+str(len(runs)),counter==[1]and receipt['loader_calls']==1)
  check('sys.path restored '+str(len(runs)),sys.path==path)
  if ambient:check('all five alias objects restored '+str(len(runs)),all(sys.modules.get(k)is v for k,v in sentinels.items()))
  out=[asdict(x)for x in rows];runs.append(dict(order=[q['source_id']for q in qs],ambient=ambient,rows=len(out),loader_calls=len(counter)))
  return out,receipt
 finally:
  sys.path[:]=path
  for k,v in saved.items():
   if v is None:sys.modules.pop(k,None)
   else:sys.modules[k]=v

def key(r):return(r['source_id'],r['security_id'],r['period_id'])
def mapping(rows):return{key(r):r for r in rows}
def run():
 start=time.monotonic();reg=api.Registry39();ids=['FORMULAIC101:022','FORMULAIC101:033','OSAP:2026.10:MomRev','JKP153:prc_highprc_252d'];qs=[reg.request(s)for s in ids]
 # Only these four representative sources; same D36 fixture constructors, no saved output body.
 baseline,br=invoke(oldapi,qs);new,nr=invoke(api,qs);check('same unique keyset',mapping(baseline).keys()==mapping(new).keys())
 check('old daily-convention counterexample reproduced',any(r['period_convention']=='YYYYMM'and '-'in r['period_id']for r in baseline))
 check('old dictionary-version counterexample reproduced',any(type(r['original_definition_version'])is dict for r in baseline))
 diffs=[]
 for k,r in mapping(new).items():
  old=mapping(baseline)[k];delta={f:dict(before=old[f],after=r[f])for f in old if old[f]!=r[f]}
  check('only two repaired row fields '+str(k),set(delta)<={'period_convention','original_definition_version'})
  check('correct daily/monthly convention '+str(k),r['period_convention']==('YYYY-MM-DD'if '-'in r['period_id']else'YYYYMM'))
  version=old['original_definition_version'];want=json.dumps(version,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)if type(version)is not str else version
  check('exact canonical sourceversion or unchanged string '+str(k),type(r['original_definition_version'])is str and r['original_definition_version']==want)
  if type(version)is dict:check('full source metadata retained '+str(k),nr['structured_source_versions'][r['source_id']]==version and json.loads(r['original_definition_version'])==version)
  diffs.append(dict(key=k,changed_fields=delta))
 check('component diagnostics unchanged',br['component_diagnostics']==nr['component_diagnostics'])
 # Original D36 ambient-context failure is demonstrated on the same public input.
 saved=sys.modules.get('context');sentinel=types.ModuleType('context');sentinel.__file__='ARTIFICIAL_UNRELATED_CONTEXT.py'
 class BadContext:
  def __init__(self,*a,**kw):raise RuntimeError('AMBIENT_CONTEXT_USED_IN_PINNED_CS')
 sentinel.Context=BadContext;sentinel.clock=cs.clock;sys.modules['context']=sentinel
 try:
  try:invoke(oldapi,[qs[1]])
  except RuntimeError as exc:check('old ambient collision reproduced',str(exc)=='AMBIENT_CONTEXT_USED_IN_PINNED_CS');old_failure=dict(type=type(exc).__name__,message=str(exc))
  else:raise AssertionError('old ambient counterexample did not fail')
 finally:
  if saved is None:sys.modules.pop('context',None)
  else:sys.modules['context']=saved
 for order in [qs,list(reversed(qs)),qs]:
  rr,rc=invoke(api,order,True);check('cross-group/repeated contaminated call full-row equality '+str(len(runs)),mapping(rr)==mapping(new));check('receipt component metadata unchanged '+str(len(runs)),rc['component_diagnostics']==nr['component_diagnostics'])
 # The old failing single-source call is also fixed, not only batched loading.
 rr,rc=invoke(api,[qs[1]],True)
 single_deltas={str(key(x)):[f for f in x if x[f]!=mapping(new)[key(x)][f]] for x in rr}
 check('single-input hash independently correct',all(x['input_manifest_hash']==hashlib.sha256(oldapi.canon({'CS_DAILY':daily}).encode()).hexdigest()for x in rr))
 for x in rr:check('single-source semantic fields equal '+str(key(x)),set(single_deltas[str(key(x))])<={'input_manifest_hash'})
 # Error exit must also restore caller aliases and path; invalid sourceversion rejects before DTO loading.
 bad=deepcopy(qs[1]);bad['source_version']='ARTIFICIAL_INVALID_VERSION';beforepath=sys.path[:];saved={k:sys.modules.get(k)for k in api.ALIASES};sent={k:types.ModuleType(k)for k in api.ALIASES};sys.modules.update(sent);loads=[]
 try:
  try:api.calculate_39_supplied([bad],context_headers={},load_payload=lambda:loads.append(1))
  except ValueError:check('negative request no payload and restoration',not loads and sys.path==beforepath and all(sys.modules.get(k)is v for k,v in sent.items()))
  else:raise AssertionError('invalid version accepted')
 finally:
  for k,v in saved.items():
   if v is None:sys.modules.pop(k,None)
   else:sys.modules[k]=v
 # Freeze is checked again after actual calls; metadata/source only, no private payload reads.
 pre=json.loads((R/'freeze_preflight.json').read_text())
 def pins(x):
  if isinstance(x,dict):
   if all(k in x for k in ('path','bytes','sha256')):yield x
   else:
    for v in x.values():yield from pins(v)
  elif isinstance(x,list):
   for v in x:yield from pins(v)
 np=0
 for p in pins(pre):
  b=Path(p['path']).read_bytes();check('frozen post binding '+p['path'],len(b)==p['bytes']and hashlib.sha256(b).hexdigest()==p['sha256']);np+=1
 result=dict(status='PASS_BOUNDED_THREE_INTERFACE_REPAIRS_PENDING_CONTROLLER_ACCEPTANCE',checks=len(checks),representative_source_ids=ids,distinct_keys=len(new),numeric_math_research=0,full39_or210_replays=0,old2138_replay=0,old_ambient_failure=old_failure,runs=runs,post_pins=np,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,real_paid_oldvalue_trace_Beta_effect_reads=0,limits=['Only D36 three defects; A39 physical-gap QA separate','Not whole533/REAL/PIT/effectiveness acceptance'])
 for name,obj in [('result.json',result),('field_differences.json',dict(same_packet=diffs,single_packet=single_deltas)),('checks.json',checks),('receipt.json',nr),('runtime_audit.json',dict(reads=sorted(reads),writes=sorted(writes),instrumentation_not_OS_sandbox=True))]:(R/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')
 print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':run()
