from pathlib import Path
from types import FunctionType,SimpleNamespace
import sys,fcntl,json,os,ast,time
H=Path(__file__).resolve().parent
sys.path.insert(0,str(H));import bridge as B
assert Path(B.__file__).resolve()==H/'bridge.py'
def make_phase(api,remaining):
 # Exact original phase AST with explicit source/module/owner globals, no short api import.
 source=B.Q/'run.py';raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='phase')
 T=B.load(B.Q/'time_budget.py','_controlled_explicit_original_time_helpers');assert Path(T.__file__).resolve()==B.Q/'time_budget.py'
 ns=dict(Path=Path,ast=ast,time=time,H=H,G=B.G,api=api,time_budget=SimpleNamespace(remaining=remaining,number=T.number));exec(compile(ast.Module(body=[node],type_ignores=[]),str(source),'exec'),ns)
 assert ns['phase'].__globals__['api'] is api and ns['phase'].__globals__['H']==H
 return ns['phase']

def phase(stage):
 cfg,p=B.release();B.selection(stage);scope=B.stage_scope(stage);kind='inspect'if stage=='inspect94'else'storage'if stage=='storage'else'compute'
 if stage!='storage':
  assert not scope.exists(),'PARTIAL_OR_PRIOR_STAGE_PRESERVED_NO_AUTORETRY';scope.mkdir(parents=True)
  ref=B.pin(H/'recover.py');B.save(scope/'ENTRY_BINDING.json',dict(entry=ref,release=B.pin(H/'RELEASE.json')))
  (scope/'recover.py').write_text("from pathlib import Path\nimport sys,hashlib,importlib.util\nr="+repr(ref)+"\np=Path(r['path']);assert hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256']\nsys.path.insert(0,str(p.parent))\ns=importlib.util.spec_from_file_location('_exact_controlled_recover',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.main(Path(__file__).resolve().parent)\n")
 else:assert scope.exists()and not(scope/'native'/p['task']/'storage.launch.json').exists(),'STORAGE_NO_RETRY'
 facade=SimpleNamespace(**vars(B.B));facade.H=H;facade.total_bytes=B.total_bytes;facade.annual_guard=B.guard
 fn=make_phase(facade,B.remaining)
 with(H/'execution.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  # No open/new native without charge can be automatically retried.
  for launch in(H/'attempts').glob('*/native/*/*.launch.json'):
   charge=launch.with_name(launch.name.replace('.launch.json','.time_charge.json'))
   assert charge.exists(),'PRIOR_UNCHARGED_NATIVE_UNKNOWN_NO_AUTO_REENTRY'
  fn(scope,p,kind)
  name=dict(partial69='PARTIAL_RESULT.json',inspect94='INSPECTION.json',remaining8='NUMERICAL_RESULT.json',storage='STORAGE_RESULT.json')[stage];record=B.native(stage,kind,name)
  r=B.doc(scope/name)
  if stage=='partial69':B.C.classify_native(B.doc(B.checked(record['exit'])),r);assert not(scope/'NUMERICAL_RESULT.json').exists()
  B.save(scope/(stage+'.STAGE_CLOSED.json'),dict(stage=stage,native=record,status='CONTROLLED_PARTIAL_ONLY'if stage=='partial69'else'INDEPENDENT94_ONLY'if stage=='inspect94'else'FULL107_PENDING_COLD'if stage=='remaining8'else'FULL107_COLD0_NOT_FULL265',formal_credit=0))
def main():
 assert len(sys.argv)==2 and sys.argv[1]in ['preflight','partial69','inspect94','remaining8','storage'];stage=sys.argv[1]
 if stage=='preflight':
  cfg,p=B.config();ns,_,holder,proof=B.bound('partial69');base=B.C.original_remaining(Path(cfg['original_day']),p,'compute',B.B);print(json.dumps(dict(status='CONTROL_METADATA_BINDING_ONLY_NOT_SELECTED_FOR_FACTOR',day=cfg['day'],block=p['id'],full_sources=len(p['sources']),expected=p['keys'],original_remaining=base,formula_calls=0)));return
 phase(stage)
if __name__=='__main__':main()
