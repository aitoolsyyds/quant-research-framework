from pathlib import Path
from types import FunctionType
import importlib.util,sys,ast,json,os,hashlib
H=Path(__file__).resolve().parent;G=H.parent;REC=G/'daily6_50_2020_recovery_v1';SOURCE=G/'other6_ordinary_execution_queue_v1/run.py'
def pin(p):
 b=Path(p).read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def main():
 assert sys.argv[1:]in[['preflight'],['run']];sys.path.insert(0,str(REC));s=importlib.util.spec_from_file_location('_root_original_daily_recovery',REC/'run.py');R=importlib.util.module_from_spec(s);s.loader.exec_module(R);R.failed_prefix();proof=R.verified();assert proof==R.doc(REC/'VERIFIED_RECOVERY.json')and R.doc(REC/'ROOT_RECOVERY_ADOPTION.json')['proof']==R.pin(REC/'VERIFIED_RECOVERY.json')
 plan=R.doc(REC/'PLAN.json');wanted=plan['future_tasks'];assert len(wanted)==len(set(wanted))==318
 m=R.load(SOURCE,'_original_daily6_remaining318');tree=ast.parse(SOURCE.read_text());fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='main');sites=[n for n in ast.walk(fn)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='jobs'for t in n.targets)and isinstance(n.value,ast.ListComp)];assert len(sites)==1
 class Select(ast.NodeTransformer):
  def visit_Assign(self,node):
   if node is sites[0]:return [node]+ast.parse("jobs=[j for j in jobs if j['task']in FUTURE_TASKS]\nassert [j['task']for j in jobs]==FUTURE_TASK_ORDER").body
   return node
 fn=Select().visit(fn);ast.fix_missing_locations(fn);jobs=R.doc(G/'other6_full_history_preparation_v1/ALL_SCOPE_READY.json')['records'];actual=[j['task']for j in jobs if j['bucket']not in {8,27,30}and j['task']in set(wanted)];assert actual==wanted
 ns=vars(m)|dict(HERE=H,FUTURE_TASKS=set(wanted),FUTURE_TASK_ORDER=wanted);ns['call']=FunctionType(m.call.__code__,ns);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(SOURCE)+':future318_projection_at_nested_assignment','exec'),ns)
 if sys.argv[1]=='preflight':print('REAL_NESTED_ASSIGNMENT_AND_EXACT318_TASK_PROJECTION_NO_FORMULA');return
 sys.path.insert(0,str(R.PIPE/'scheduler_v2'));from processes import process_identity
 R.save(H/'STARTED.json',dict(pid=os.getpid(),identity=process_identity(os.getpid()),source=pin(SOURCE),program=pin(Path(__file__)),root_recovery_adoption=pin(REC/'ROOT_RECOVERY_ADOPTION.json'),future_tasks=wanted))
 try:ns['main']()
 except BaseException as e:R.save(H/'FAILURE.json',dict(status='ORIGINAL_FUTURE_QUEUE_FAILED_PRESERVED',error=repr(e)));raise
if __name__=='__main__':main()
