"""Private original finite188 day functions; one runtime per <=4-day original block."""
from pathlib import Path
from collections import Counter
import ast,hashlib,importlib.util,json,os,sys,time
from types import FunctionType
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent
TEMPLATE=GOAL/'technical_finite_first8_preparation_v1/recover.py'
def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p.resolve()),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(r):assert pin(r['path'])==r,'PIN_DRIFT';return Path(r['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,j):
 with Path(p).open('x')as f:json.dump(j,f,indent=2);f.write('\n')
 return pin(p)
def module(p,name):
 sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m

def bound(scope):
 scope=Path(scope);plan=doc(scope/'PLAN.json');original=module(TEMPLATE,'_finite209_queue_original_template');ns=dict(vars(original),HERE=scope,time=time,NUMERIC_SAMPLES=0,SHARED_RUNTIME=None,COMMON_PREPARE_EXIT=scope/'native'/plan['task']/'prepare.exit.json')
 for name,v in vars(original).items():
  if isinstance(v,FunctionType)and v.__globals__ is vars(original):
   clone=FunctionType(v.__code__,ns,v.__name__,v.__defaults__,v.__closure__);clone.__kwdefaults__=v.__kwdefaults__;ns[name]=clone
 proof={}
 tree=ast.parse(TEMPLATE.read_text())
 for name in ['context','prepare','compute']:
  node=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name==name);source=ast.get_source_segment(TEMPLATE.read_text(),node);text=source;changes=[]
  def edit(old,new):
   nonlocal text
   assert text.count(old)==1,('EXACT_BINDING_SITE',name,old,text.count(old));text=text.replace(old,new);changes.append((old,new))
  if name=='context':edit("assert shared[:8]==plan['sources'] and not set(plan['sources']).intersection(rec),'EXACT_FIRST8_ORIGINAL_EFFECTIVE_ORDER'","finite=[s for s in allids if s not in rec]\n assert plan['sources']==finite and len(finite)==len(set(finite))==188,'EXACT_FROZEN_FULL_FINITE188'")
  if name=='prepare':
   edit("assert len(cases)==1 and cases[0]['key'][2]=='TALIB::SMA','ORIGINAL_PRESPECIFIED_SMA_ONLY'","assert len(cases)==NUMERIC_SAMPLES and all(x['key'][2]=='TALIB::SMA'for x in cases),'ORIGINAL_PRESPECIFIED_SMA_PROJECTION'")
   edit('FIRST8_ORIGINAL_API_SUBSET_PREPARE0_NO_FACTOR','FINITE188_FROZEN_DAY_METADATA_NOT_FACTOR')
  if name=='compute':
   edit("HERE/'native/finite8.109467.20240102/prepare.exit.json'","COMMON_PREPARE_EXIT")
   start=text.index(' batch,codec,rt,frame=base.runtime(req)');end=text.index(' view,slots,visible,opens=annual.PRODUCER.clip',start)
   edit(text[start:end]," batch,codec,rt,frame,provenance,obs,opening=SHARED_RUNTIME\n")
   edit('def record(stage,sid,count=None,error=None):','def record(stage,sid,count=None,error=None,elapsed=None):')
   edit('dict(stage=stage,source_id=sid,returned_rows=count,error=error,pid=os.getpid(),rss=observe.current_rss())','dict(stage=stage,source_id=sid,returned_rows=count,error=error,pid=os.getpid(),rss=observe.current_rss(),at_monotonic=time.monotonic(),elapsed_seconds=elapsed)')
   edit("record('source_enter',sid)","started=time.monotonic();record('source_enter',sid)")
   edit("record('source_error',sid,error=type(exc).__name__)","record('source_error',sid,error=type(exc).__name__,elapsed=time.monotonic()-started)")
   edit("record('source_return',sid,count=len(answer))","record('source_return',sid,count=len(answer),elapsed=time.monotonic()-started)")
   edit('assert found==set(gold)and len(found)==1','assert found==set(gold)and len(found)==NUMERIC_SAMPLES')
   edit('original_numeric_samples=1','original_numeric_samples=NUMERIC_SAMPLES')
   edit('before_original_finite8','before_original_finite188_day200');edit('after_original_finite8','after_original_finite188_day200')
   edit("with output.open('xb')as f:","payload_bytes=sum(len(codec.fiscal.line(row))for row in rows);RESOURCE_ROOM(payload_bytes)\n with output.open('xb')as f:")
   edit('other7_sources_not_independently_arithmetic_recomputed','other_sources_not_independently_arithmetic_recomputed')
   edit('FINITE_FIRST8_NATIVE_API_EXACT_GROUP_AND_ORIGINAL1_SMA_SAMPLE0_PARTIAL_ONLY','FINITE188_ORIGINAL_DAY209_AND_PROJECTED_GOLD_ONLY')
  inverse=text
  for old,new in reversed(changes):assert inverse.count(new)==1;inverse=inverse.replace(new,old)
  assert ast.dump(ast.parse(inverse),include_attributes=False)==ast.dump(ast.parse(source),include_attributes=False)
  # Original clipping, supported NativePrefix.rows, core validation, original visitor calls remain exact.
  def numerical_calls(s):
   return [ast.dump(n,include_attributes=False)for n in ast.walk(ast.parse(s))if isinstance(n,ast.Call)and ast.unparse(n.func)in ['annual.PRODUCER.clip','batch.NativePrefix','batch.NativePrefix(rt, NATIVE, slots, visible, opens, provenance).rows','core.validate_rows','original_evaluate','qa.original_visit','visitor']]
  assert numerical_calls(text)==numerical_calls(source),'ORIGINAL_DAY_MATH_VALIDATION_CALLS'
  exec(compile(text,str(TEMPLATE)+':private_queue_day_parameters','exec'),ns);proof[name]=dict(reverse_AST_exact=True,original_day_math_validation_calls_exact=True,sites=len(changes))
 return ns,proof

def phase_evidence(scope,kind,result_name):
 p=Path(scope);task=doc(p/'PLAN.json')['task'];e=doc(p/'native'/task/(kind+'.exit.json'));l=doc(p/'native'/task/(kind+'.launch.json'));r=doc(p/result_name)
 assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==r['pid']and e['identity']==l['identity'],'EXACT_NATIVE_SUCCESS_REQUIRED'
 assert l['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(p/'recover.py'),kind,task]and l['rss_cap']==1<<30,'EXACT_ARGV_AND_CAP'
 sys.path.insert(0,str(GOAL.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
 assert process_identity(e['pid'])is None,'PRODUCER_STILL_LIVE'
 return dict(launch=pin(p/'native'/task/(kind+'.launch.json')),exit=pin(p/'native'/task/(kind+'.exit.json')),result=pin(p/result_name))

def control_checks():
 plan=doc(HERE/'PLAN.json')
 assert plan['migration_binding_status']=='STABLE_ORIGINAL_CANONICAL_RESTORED'and str(HERE).startswith('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/'),'STABLE_CANONICAL_REQUIRED'
 for r in plan['source_pins']+doc(HERE/'CODE_RELEASE.json')['pins']:checked(r)
 assert plan['pending_finite_days']==246 and plan['pending_finite_keys']==51414 and len(plan['blocks'])==62
 return plan
