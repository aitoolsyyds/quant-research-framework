"""CPU gate only around frozen original native phases; exact scope/module/charge binding."""
from pathlib import Path
from types import SimpleNamespace
import ast,importlib.util,sys,json,hashlib,os,time,fcntl,subprocess
H=Path(__file__).resolve().parent;G=H.parent;SCOPES={'34.2023':'month61_34_2023_microbatch_process_v1'}
def pin(p):
 p=Path(p);h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):h.update(b);n+=len(b)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,x):
 with Path(p).open('x')as f:json.dump(x,f,indent=2);f.write('\n')
def checked(r):assert pin(r['path'])==r,'SOURCE_DRIFT'
def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
raw=(G/'technical_generic_expected_eight_queue_v1/run.py').read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='cpuwait');exec(compile(ast.Module(body=[fn],type_ignores=[]),'<original_cpuwait_three_windows>','exec'),globals())
def owner_binding(module,expected,scope):
 assert module.H==expected and module.ID==scope and Path(module.__file__)==expected/'run.py','EXACT_FROZEN_MODULE_OWNER_SCOPE'
 for name in ['metadata','job','native','supervisor','compute_one']:
  fn=getattr(module,'_frozen_supervisor',module.supervisor)if name=='supervisor'else getattr(module,name)
  assert fn.__globals__['H']==expected and fn.__globals__['ID']==scope,'EXACT_FUNCTION_OWNER_SCOPE'
def install_control_override(R):
 source=Path(R.__file__).read_text();fn=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='compute_one');text=ast.get_source_segment(source,fn);old="control=H/'native_runs'/f'a{index:03d}'";new="control=(ISOLATED_CONTROL_009 if index==9 else H/'native_runs'/f'a{index:03d}')";assert text.count(old)==1
 changed=text.replace(old,new);assert ast.dump(ast.parse(changed.replace(new,old)))==ast.dump(ast.parse(text));R.ISOLATED_CONTROL_009=H/'isolated_native_runs/a009';exec(compile(changed,str(R.__file__)+':only_unstarted_009_control_directory','exec'),vars(R))
def resume_front(E,R):
 p=R.metadata()
 for i in range(2,9):assert R.verify_segment(i)==doc(E/'accepted'/f'{i:03d}.json')
 for row in p['segments'][7:]:assert not(R.STATE/'attempts'/R.ID/f'compute-{row["index"]:03d}').exists()and not(R.OUT/'producer_attempts'/f'{row["index"]:03d}').exists()
 seg=R.load(E/'segment.py','_exact_current_preserved_prefix');before=seg.existing(R.OUT,R.doc(R.OUT/'plan.json'));row=next(x for x in p['segments']if x['index']==9);assert len(before)==row['before_parts']and sum(x['keys']for x in before)==row['retained_keys'];assert R.ISOLATED_CONTROL_009==H/'isolated_native_runs/a009'and not R.ISOLATED_CONTROL_009.exists();return dict(prior_native_indices=list(range(2,9)),retained_keys=sum(x['keys']for x in before),remaining_segments=5,old009_control_preserved=pin(E/'native_runs/a009/COMPUTE_BUDGET_AFTER.json'))
def bound(short):
 E=G/SCOPES[short];scope='month61.'+short;sys.path.insert(0,str(E));load(E/'micro_context.py','micro_context');R=load(E/'run.py','_exact_frozen_monthly_controller');R.time=time;install_control_override(R);owner_binding(R,E,scope);R.metadata();return E,R

def budget_binding(E,R,index,floor):
 b=R.load(E/'micro_budget.py','_exact_own_budget_reader');assert Path(b.__file__)==E/'micro_budget.py'and b.H==E and b.ID==R.ID,'EXACT_BUDGET_MODULE_OWNER_SCOPE';a=b.account(index);assert a['total_seconds']==3600 and a['charged_seconds']>=floor['charged_seconds']and all(x in a['records']for x in floor['records']),'PAST_COMPUTE_CHARGES_CANNOT_DISAPPEAR';return a

def verify_release():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
def main():
 assert len(sys.argv)==3 and sys.argv[1]=='run'and sys.argv[2]in SCOPES;short=sys.argv[2];verify_release();E,R=bound(short);resume=resume_front(E,R);C=H/short;C.mkdir();save(C/'RESUME_FRONT.json',resume);floor=budget_binding(E,R,9,dict(charged_seconds=0,records=[]));save(C/'INITIAL_ACTUAL_CHARGE.json',floor)
 with(C/'controller.lock').open('x')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);sys.path.insert(0,str(R.PIPE/'scheduler_v2'));from processes import process_identity
  save(C/'STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),argv=sys.argv,frozen_controller=pin(E/'run.py'),frozen_release=pin(E/'RELEASE.json'),wrapper_release=pin(H/'RELEASE.json'),scope=R.ID,initial_budget=floor,official_write=False));original=R.supervisor;R._frozen_supervisor=original
  def gated_supervisor(index,control):
   owner_binding(R,E,R.ID);m=original(index,control);phase=m.phase
   def gated_phase(*args,**kw):
    assert args[1]['task']['id']==R.ID and args[2]in ['compute','check'];verify_release();cpuwait(C);verify_release();owner_binding(R,E,R.ID)
    if args[2]=='compute':budget_binding(E,R,index,floor)
    return phase(*args,**kw)
   m.phase=gated_phase;return m
  R.supervisor=gated_supervisor
  try:
   # Actual first-part proof must exist before automatic remaining work.
   argv=sys.argv
   try:
    save(C/'PRIOR_SEGMENTS_VERIFIED.json',dict(indices=list(range(2,9)),accepted=[pin(E/'accepted'/f'{i:03d}.json')for i in range(2,9)],new_first_009_not_yet_run=True))
    sys.argv=[str(E/'run.py'),'continue'];R.main()
   finally:sys.argv=argv
   save(C/'TERMINAL.json',dict(status='FROZEN_ORIGINAL_ALL_SEGMENTS_CHECK_COLLECTOR_COMPLETE_WAIT_ROOT',verified=pin(E/'VERIFIED_RECOVERY.json'),official_write=False))
  except BaseException as e:save(C/'FAILED.json',dict(error=repr(e),scope=R.ID,status='REAL_FAILURE_NO_RETRY',official_write=False));raise
if __name__=='__main__':main()
