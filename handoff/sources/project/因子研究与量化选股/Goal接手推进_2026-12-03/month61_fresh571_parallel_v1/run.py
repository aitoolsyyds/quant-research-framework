"""Original GC entry per immutable disjoint bucket lane. No formula/checker/node changes."""
from pathlib import Path
from types import FunctionType
import ast,copy,importlib.util,json,sys,os,time,fcntl
H=Path(__file__).resolve().parent;G=H.parent;GC=G/'month61_gc_execution_v1';sys.path.insert(0,str(GC))
s=importlib.util.spec_from_file_location('_frozen_original_monthly_queue',GC/'run.py');M=importlib.util.module_from_spec(s);s.loader.exec_module(M)
pin,doc,checked,need,save=M.pin,M.doc,M.checked,M.need,M.save
RESOURCE={'WORKER_GROUP_RSS_CAP','TIMEOUT','OUTPUT_DISK_CAP','RESOURCE_OR_TIME_LIMIT'}

def manifest():
 p=doc(H/'PLAN.json')
 for r in p['pins']+doc(H/'RELEASE.json')['pins']:checked(r)
 original=M.verify_code();rows={x['scope']:x for x in original['jobs']}
 need(all(rows[x['scope']]==x for x in p['jobs']),'EXACT_ORIGINAL_JOB_ROWS')
 return p,original

def front(rows):
 statuses=[]
 for row in rows:
  scope=row['scope'];node,_=M.job(scope);control=GC/'native_runs'/scope
  if(control/'TERMINAL.json').exists():need(M.collect_scope(scope)['eligible'],'REAL_PASSED_REUSE');status='PASSED_REUSED'
  elif(control/'TERMINAL_FAILED.json').exists():status='FAILED_PRESERVED_NO_RETRY'
  else:M.scope_front(scope,node);status='FRESH_ORIGINAL_FRONT_PASS'
  statuses.append(dict(scope=scope,status=status))
 return statuses

def bucket_main(bucket,rows,original):
 fn=next(n for n in ast.parse((GC/'run.py').read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='main');before=ast.dump(fn);edits=[];reverse={}
 replacements={"H / 'queue.lock'":"CONTROL / 'bucket_leases' / (BUCKET + '.lock')","H / 'attempts'":"CONTROL / 'attempts' / BUCKET","H / 'PROGRESS.next.json'":"CONTROL / 'bucket_progress' / (BUCKET + '.next.json')","H / 'PROGRESS.json'":"CONTROL / 'bucket_progress' / (BUCKET + '.json')"}
 class Paths(ast.NodeTransformer):
  def visit_BinOp(self,n):
   text=ast.unparse(n)
   if text in replacements:
    new=ast.parse(replacements[text],mode='eval').body;edits.append(text);reverse[ast.dump(new)]=copy.deepcopy(n);return ast.copy_location(new,n)
   return self.generic_visit(n)
 fn=Paths().visit(fn);need(len(edits)==len(set(edits))==4,'ONLY_FOUR_CONTROL_PATH_EDITS')
 class Undo(ast.NodeTransformer):
  def visit_BinOp(self,n):
   return copy.deepcopy(reverse[ast.dump(n)])if ast.dump(n)in reverse else self.generic_visit(n)
 need(ast.dump(Undo().visit(copy.deepcopy(fn)))==before,'ORIGINAL_MAIN_REVERSE_AST_EXACT');ast.fix_missing_locations(fn)
 ns=vars(M)|dict(CONTROL=H,BUCKET=f'bucket_{bucket:02d}',verify_code=lambda:original|dict(jobs=rows));exec(compile(ast.Module(body=[fn],type_ignores=[]),str(GC/'run.py')+':bucket_job_projection_control_paths_only','exec'),ns)
 return ns['main'],edits

def preflight():
 p,original=manifest();rows=front(p['jobs']);bucket_rows={b:[x for x in p['jobs']if int(x['scope'].split('.')[1])==b]for b in p['buckets']}
 for b,jobs in bucket_rows.items():
  bucket_main(b,jobs,original);node,_=M.job(jobs[0]['scope']);sup=M.supervisor(jobs[0]['scope'],node);need(callable(sup.phase)and callable(sup.stop),'ORIGINAL_NATIVE_INTERFACE')
 return dict(status='FRESH571_ORIGINAL_FRONTS_AND_NATIVE_INTERFACES_PASS_NO_COMPUTE',scopes=len(rows),keys=sum(x['keys']for x in p['jobs']),lanes=p['lanes'],states=rows,source_kernel_checker_nodes_unchanged=True,formal_credit=0)

def resource_stop(bucket):
 files=sorted((H/'attempts'/f'bucket_{bucket:02d}').glob('*/TERMINAL_STOPPED.json'));need(files,'NO_REAL_BUCKET_STOP_RECEIPT');r=doc(files[-1]);need(len(r['failed'])>=2,'ORIGINAL_TWO_FAILURE_THRESHOLD')
 for scope in r['failed']:
  need(int(scope.split('.')[1])==bucket,'BUCKET_FAILURE_OWNERSHIP');node,_=M.job(scope);exits=[doc(x)for x in(M.STATE/'attempts'/scope).glob(f'*-{node["attempt"]:03d}/exit.json')];need(any(e.get('reason')in RESOURCE for e in exits),'ONLY_ACTUAL_RESOURCE_FAILURE_ISOLATED')
 return dict(bucket=bucket,status='BUCKET_RESOURCE_STOP_PRESERVED_OTHER_BUCKETS_INDEPENDENT',receipt=pin(files[-1]),completed=r['completed'],failed=r['failed'])

def run(lane):
 p,original=manifest();chosen=next(x for x in p['lanes']if x['id']==lane);rows=[x for x in p['jobs']if int(x['scope'].split('.')[1])in chosen['buckets']];front(rows)
 for name in ['lane_leases','bucket_leases','bucket_progress','attempts','lane_results']:(H/name).mkdir(exist_ok=True)
 with(H/'lane_leases'/(lane+'.lock')).open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);attempt=H/'attempts'/f'{lane}_{time.time_ns()}_{os.getpid()}';attempt.mkdir();save(attempt/'STARTED.json',dict(pid=os.getpid(),identity=M.process_identity(os.getpid()),argv=list(sys.argv),runtime_argv=list(sys.orig_argv),lane=chosen,release=pin(H/'RELEASE.json'),plan=pin(H/'PLAN.json'),resource_selection_by_root=True,formal_credit=0));results=[]
  for bucket in chosen['buckets']:
   manifest();jobs=[x for x in rows if int(x['scope'].split('.')[1])==bucket];main,_=bucket_main(bucket,jobs,original);argv=sys.argv
   try:
    sys.argv=[str(GC/'run.py'),'run'];main();terminal=sorted((H/'attempts'/f'bucket_{bucket:02d}').glob('*/TERMINAL.json'))[-1];results.append(dict(bucket=bucket,status='ORIGINAL_BUCKET_QUEUE_TERMINAL',receipt=pin(terminal),summary=doc(terminal)))
   except KeyboardInterrupt:raise
   except BaseException:
    try:isolated=resource_stop(bucket)
    except BaseException:save(attempt/'STOPPED_SYSTEMIC_OR_UNKNOWN.json',dict(bucket=bucket,results=results,failed_scope_preserved=True,formal_credit=0));raise
    results.append(isolated)
   finally:sys.argv=argv
   temp=H/'lane_results'/(lane+'.next.json');temp.write_text(json.dumps(results,indent=2));os.replace(temp,H/'lane_results'/(lane+'.json'))
  save(attempt/'TERMINAL.json',dict(status='LANE_SCOPES_TERMINAL_OR_DEFERRED_NOT_FORMAL_COMPLETION',results=results,formal_credit=0))
if __name__=='__main__':
 if sys.argv[1:]==['preflight']:print(json.dumps(preflight(),ensure_ascii=False))
 else:need(len(sys.argv)==3 and sys.argv[1]=='run','EXACT_CLI');run(sys.argv[2])
