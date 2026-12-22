"""Final B22 public ARTIFICIAL API QA. No old210 calls or old real output reads."""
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
  if not p.is_relative_to(R):raise RuntimeError('WRITE_OUTSIDE_D36:'+str(p))
  writes.add(str(p));return
 if p.suffix in ('.parquet','.npz','.csv','.gz','.zip','.tar')or any(s in p.name for s in ('raw_values','feature_rows','full_state.json','target_evidence','calculation_evidence')):raise RuntimeError('PRIVATE_OR_OLD_VALUE_BODY_FORBIDDEN:'+str(p))
 if p.suffix not in ('.py','.json','.pyc','.so','.txt'):raise RuntimeError('NON_PUBLIC_PROJECT_FILE:'+str(p))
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
api=load('D36_final_B22_api',B/'api.py')
with clean_scope():
 sys.path.insert(0,str(C36));fixture=load('D36_cs_fixture',C36/'artificial_fixtures.py');daily=fixture.fixture(nids=5,nperiods=260);monthly=fixture.fixture('monthly',20,40);cs=load('D36_exact_C38_direct',CS/'component.py')
with clean_scope():
 rfcomp=load('D36_exact_C37_direct',RF/'component.py');sys.modules['component']=rfcomp;rffixture=load('D36_rf_fixture',RF/'fixtures.py');rf=rffixture.fixture()
packet=dict(CS_DAILY=daily,CS_MONTHLY=monthly,RF_DAILY=rf)

def run():
 start=time.monotonic();checks=[];issues=[];registry=api.Registry();calls=[registry.request(s)for s in registry.data['records']]
 def check(n,ok):assert ok,n;checks.append(n)
 def runapi(qs,pack=packet):
  fam={q['dto_family']for q in qs};payload={k:pack[k]for k in fam};counts=[];headers={f:dict(origin='ARTIFICIAL',frequency='monthly'if f=='CS_MONTHLY'else'daily')for f in fam};oldpath=sys.path[:];oldaliases={k:sys.modules.get(k)for k in ['context','component','api','fixtures','artificial_fixtures']}
  rows,receipt=api.calculate_supplied(qs,context_headers=headers,load_payload=lambda:(counts.append(1)or payload));check('one loader '+str(len(checks)),counts==[1]and receipt['loader_calls']==1);check('path and aliases restored '+str(len(checks)),sys.path==oldpath and all(sys.modules.get(k)is v for k,v in oldaliases.items()));return rows,receipt
 check('exact39 registered',len(calls)==39 and set(registry.data['groups'])=={'CS34','RF5'})
 check('actual C38 entry pin',Path(registry.data['groups']['CS34']['entry']['path']).resolve()==CS.resolve()/'component.py')
 # All final API bytes:5 dailyIDs differs from producer4; 420 total new ARTIFICIAL rows.
 rows,receipt=runapi(calls);out=[asdict(x)for x in rows];check('all39 final actual invocation',len({r['source_id']for r in out})==39);check('420 full request keys',len(out)==receipt['expected_keys']==receipt['actual_keys']==420)
 direct={}
 for q in calls:
  m=rfcomp if q['group']=='RF5'else cs;dto=packet[q['dto_family']];z=m.calculate(m.request(q['source_id']),dto);direct[q['source_id']]=z
 expected={(sid,r['security_id'],r['period_id']):r for sid,z in direct.items()for r in z['rows']};mapping={'VALID':'FINITE','NULL':'SOURCE_NULL','HELD':'HELD'}
 daily_period_errors=[];version_type_errors=[]
 for feature in rows:
  r=asdict(feature);sid=r['source_id'];c=expected[sid,r['security_id'],r['period_id']];meta=registry.data['records'][sid]
  check('component raw/state '+str((sid,r['security_id'],r['period_id'])),r['raw_value']==c['raw']and r['value_status']==mapping[c['status']])
  expectedclock=c.get('latest_input_available_at',c.get('latest_dependency_available_at'));check('component clocks '+str((sid,r['security_id'],r['period_id'])),r['signal_available_at']==c['signal_available_at']and r['latest_input_available_at']==expectedclock)
  check('typed float NULL '+str((sid,r['security_id'],r['period_id'])),r['value_kind']=='float'and(r['raw_value']is None)==(r['value_status']!='FINITE')and r['direction']is None)
  check('source/project/unit/evidence '+str((sid,r['security_id'],r['period_id'])),r['original_definition_version']==meta['source_version']and r['project_definition_version']==meta['project_version']and r['unit_basis']==meta['unit']and r['evidence_ref'].startswith('supplied:'))
  if sid.startswith('FORMULAIC')and r['period_convention']!='YYYY-MM-DD':daily_period_errors.append(dict(source_id=sid,security_id=r['security_id'],period_id=r['period_id'],actual_convention=r['period_convention']))
  annotation=type(feature).__annotations__.get('original_definition_version')
  if annotation in (str,'str')and not isinstance(r['original_definition_version'],str):version_type_errors.append(dict(source_id=sid,security_id=r['security_id'],actual_type=type(r['original_definition_version']).__name__,annotation=str(annotation)))
  # RF locator and CS diagnostics must survive conversion without a second source lookup.
  check('component sidecar exact '+sid,receipt['component_diagnostics'][sid]==direct[sid])
 if daily_period_errors:issues.append(dict(id='D36-DAILY-PERIOD-CONVENTION-001',severity='P2',count=len(daily_period_errors),examples=daily_period_errors[:3],cause='B21.make_feature hardcodes YYYYMM while B22 forwards daily YYYY-MM-DD period IDs'))
 if version_type_errors:issues.append(dict(id='D36-STRUCTURED-VERSION-TYPE-001',severity='P2',count=len(version_type_errors),examples=version_type_errors[:3],cause='B21.make_feature forwards dict source_version into FeatureRow original_definition_version:str; fixed lane used canonical string'))
 # Literal representative033 answer, independently pair-counted across complete current pool.
 def drow(p,t):return next(r for r in daily['rows']if r['security_id']==p and r['index']==t)
 literal=[]
 for q in daily['schedules']:
  t=q['asof_index'];ps=daily['pools'][t]['members'];v={p:F.from_float(drow(p,t)['fields']['open']['value'])/F.from_float(drow(p,t)['fields']['close']['value'])-1 for p in ps};n=len(v);ranks={p:F(2*sum(x<a for x in v.values())+sum(x==a for x in v.values())+1,2*n)for p,a in v.items()}
  for r in out:
   if r['source_id']=='FORMULAIC101:033'and r['period_id']==q['period_id']:
    ans=ranks.get(r['security_id']);check('033 literal '+r['security_id']+r['period_id'],r['raw_value']==(float(ans)if ans is not None else None));literal.append(dict(source_id=r['source_id'],security_id=r['security_id'],period=r['period_id'],answer=str(ans),actual=r['raw_value']))
 # RF literal prc ratio independent of C output; no formula-source research.
 for q in rf['schedules']:
  year=q['period_id'][:4]
  for p in rf['ids']:
   ps=[F.from_float(r['fields']['price_split']['value'])for r in sorted(rf['rows'],key=lambda r:r['date'])if r['security_id']==p and r['date'].startswith(year)];ans=ps[-1]/max(ps);r=next(r for r in out if r['source_id']=='JKP153:prc_highprc_252d'and r['security_id']==p and r['period_id']==q['period_id']);check('RF split price literal '+p+year,r['raw_value']==float(ans));literal.append(dict(source_id=r['source_id'],security_id=p,period=q['period_id'],answer=str(ans),actual=r['raw_value']))
 # Entire packet fingerprint and DTO families prove one load and no day/month remapping.
 want=hashlib.sha256(api.canon(packet).encode()).hexdigest();check('actual packet hash typed provenance',all(r['input_manifest_hash']==want for r in out)and receipt['logical_input_manifest_hash']==want)
 denied=[]
 for field,value in [('roles',[]),('source_version','wrong'),('parameters',{'wrong':1}),('origin','REAL')]:
  bad=deepcopy(calls[0]);bad[field]=value
  try:api.calculate_supplied([bad],context_headers={},load_payload=lambda:denied.append(1))
  except (ValueError,KeyError,TypeError):check('invalid '+field+' rejected before loader',True)
  else:raise AssertionError('accepted '+field)
 check('bad metadata zero loaders',not denied)
 csq=next(q for q in calls if q['source_id']=='FORMULAIC101:033');rfq=next(q for q in calls if q['source_id']=='JKP153:ami_126d')
 wrong=deepcopy(daily);wrong['pools'][-1]['members']=wrong['pools'][-1]['members'][:-1];rr,_=runapi([csq],dict(CS_DAILY=wrong));check('incomplete CS pool held',any(x.value_status=='HELD'for x in rr))
 wrong=deepcopy(rf);next(r for r in wrong['rows']if r['security_id']=='ARTIFICIAL:A'and r['date']=='2020-12-15')['fields']['volume']['unit']='USD';rr,_=runapi([rfq],dict(RF_DAILY=wrong));check('unit held local security',any(x.security_id=='ARTIFICIAL:A'and x.period_id=='202012'and x.value_status=='HELD'for x in rr)and all(x.value_status=='FINITE'for x in rr if x.security_id=='ARTIFICIAL:B'))
 wrong=deepcopy(daily);wrong['schedules'][-1]['signal_available_at']=wrong['calendar'][0]['close_at']
 try:runapi([csq],dict(CS_DAILY=wrong))
 except ValueError:check('early CS clock rejected',True)
 else:raise AssertionError('early clock accepted')
 # Final namespace interactions, without any old210 calculation.
 mixed=[next(q for q in calls if q['source_id']=='FORMULAIC101:022'),rfq,csq];a,_=runapi(mixed);z,_=runapi(list(reversed(mixed)));key=lambda x:(x.source_id,x.security_id,x.period_id);check('CS_RF_CS reverse request full-row equality',{key(x):asdict(x)for x in a}=={key(x):asdict(x)for x in z})
 # Ambient unrelated context is a real common-module collision, not a changed source.
 previous=sys.modules.get('context');ambient=types.ModuleType('context');ambient.__file__='ARTIFICIAL_UNRELATED_CONTEXT.py'
 class AmbientContext:
  def __init__(self,*a,**kw):raise RuntimeError('AMBIENT_CONTEXT_USED_IN_PINNED_CS')
 ambient.Context=AmbientContext;ambient.clock=cs.clock;sys.modules['context']=ambient;ambient_loads=[]
 try:
  api.calculate_supplied([csq],context_headers={'CS_DAILY':dict(origin='ARTIFICIAL',frequency='daily')},load_payload=lambda:(ambient_loads.append(1)or {'CS_DAILY':daily}))
 except Exception as exc:
  issues.append(dict(id='D36-AMBIENT-CONTEXT-ISOLATION-001',severity='P2',exception=type(exc).__name__,message=str(exc),loader_calls=len(ambient_loads),restored=sys.modules.get('context')is ambient,cause='B22.isolated saves/restores aliases but does not clear them before C38 imports frozen C36 from context'))
 finally:
  if previous is None:sys.modules.pop('context',None)
  else:sys.modules['context']=previous
 summary=dict(status='ISSUES_FINAL_API_CONTRACT_OR_NAMESPACE',checks=len(checks),final_API_source_calls=39,rows=len(out),states={s:sum(r['value_status']==s for r in out)for s in ['FINITE','SOURCE_NULL','HELD']},independent_component_comparisons=len(out),literal_answers=len(literal),issues=issues,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,old210_replays=0,real_paid_oldvalue_trace_Beta_reads=0)
 for name,obj in [('result.json',summary),('final_API_rows.json',out),('component_diagnostics.json',receipt),('literal_answers.json',literal),('runtime_audit.json',dict(project_reads=sorted(reads),writes=sorted(writes),not_OS_sandbox=True))]:(R/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')
 print(json.dumps({k:v for k,v in summary.items()if k not in ['issues']},ensure_ascii=False));print(json.dumps(issues,ensure_ascii=False))
if __name__=='__main__':run()
