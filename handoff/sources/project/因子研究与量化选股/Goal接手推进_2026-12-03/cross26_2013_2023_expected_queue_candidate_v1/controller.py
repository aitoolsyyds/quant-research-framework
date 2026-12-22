"""Fixed11year expected/promotion queue. Original input receipts and ns1 entry; no factor."""
from pathlib import Path
import json,sys,ast,importlib.util,os,time,fcntl,subprocess
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'cross26_2013_2023_input_queue_candidate_v1';P=G/'cross26_remaining_years_preparation_v1';YEARS=tuple(map(str,range(2013,2024)));PY=G.parents[1]/'.venv-qlib/bin/python'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
E=load(Q/'entry.py','_existing_input_metadata_gate_expected11')
# Load only original arithmetic-free receipt functions: no input driver or prepare call.
ns=dict(E=E,Path=Path,G=G);tree=ast.parse((Q/'run.py').read_text())
for name in ['native','file_stamp','accepted_input']:
 f=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name==name);exec(compile(ast.Module(body=[f],type_ignores=[]),str(Q/'run.py')+':receipt_only','exec'),ns)
accepted_input=ns['accepted_input'];pin,need,checked=E.pin,E.need,E.checked
S=load(G/'cross26_2011_remaining_segments_v1/run.py','_existing_phase_expected11');phase_supervisor=S.phase_supervisor
sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity

def doc(p):return json.loads(Path(p).read_text())
def own(y):need(y in YEARS,'FIXED11YEARS');return P/y/'bucket_00'
def task(y):own(y);return f'cross26.{y}.bucket00.expected'
def verify_release():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
def atomic(p,r):return E.atomic(p,r)
def owner_live(binding):
 current=process_identity(binding['pid'])
 if current is None:return False
 need(list(current)==binding['identity'],'INPUT_OWNER_PID_REUSED');return True

def input_failure():
 need(not(Q/'FAILED.json').exists(),'INPUT_QUEUE_FAILED_PRESERVE')
 for y in YEARS:
  d=Q/'years'/y/'native'/E.task(y)
  for kind in ['metadata','prepare','input_qa']:
   p=d/(kind+'.exit.json')
   if p.exists():
    e=doc(p);need(e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason']is None,'INPUT_NATIVE_FAILED:'+y+':'+kind)

def child_snapshot(binding):
 # A disappearing child may be between real wait and receipt publication; parent identity remains required.
 rows=[]
 for y in YEARS:
  d=Q/'years'/y/'native'/E.task(y)
  for kind in ['metadata','prepare','input_qa']:
   lp=d/(kind+'.launch.json');ep=d/(kind+'.exit.json')
   if not lp.exists()or ep.exists():continue
   l=doc(lp);need(l['argv']==[str(PY),'-B','-u',str(Q/'years'/y/'recover.py'),kind,E.task(y)] and l['rss_cap']==1<<30,'EXACT_ACTIVE_INPUT_CHILD_ARGV')
   current=process_identity(l['pid'])
   if current is not None:
    need(list(current)==l['identity'],'INPUT_CHILD_PID_REUSED');probe=subprocess.run(['ps','-p',str(l['pid']),'-o','ppid='],capture_output=True,text=True);ppid=probe.stdout.strip()
    if not ppid:
     current=process_identity(l['pid']);need(current is None and owner_live(binding),'CHILD_PARENT_PROBE_DRIFT')
    else:need(ppid==str(binding['pid']),'ACTUAL_INPUT_CHILD_PARENT')
   rows.append(dict(launch=pin(lp),current_identity=current,receipt_publish_gap=current is None))
 return rows

def input_ready(y):
 receipt=Q/'years'/y/'ACCEPTED_INPUT.json'
 if not receipt.exists():return None
 expected=doc(receipt);now=accepted_input(y);need(expected==now,'ACTUAL_ACCEPTED_INPUT_METADATA_DRIFT');return dict(receipt=pin(receipt),input=now)

def wait_input(y,deadline):
 start=time.monotonic();binding=doc(H/'INPUT_OWNER_BINDING.json');last=None
 while True:
  input_failure();ready=input_ready(y)
  if ready:return ready
  need(time.monotonic()<deadline and time.monotonic()-start<=4*3600,'BOUNDED_INPUT_WAIT_EXPIRED')
  live=owner_live(binding);children=child_snapshot(binding);need(live,'INPUT_OWNER_ENDED_WITHOUT_YEAR_ACCEPTANCE')
  if children!=last:
   atomic(H/'wait_observations'/f'{y}.{time.time_ns()}.json',dict(year=y,owner=binding,children=children));last=children
  time.sleep(15)

def scope(y):
 r,b=E.verify_metadata(y);samples=doc(own(y)/'PRESPECIFIED_SAMPLES.json');need(samples['sample_count']==len(samples['samples']) and not samples['production_factor_results_opened'],'ORIGINAL_SAMPLE_PLAN_NOT_PRODUCER_SELECTED');return r,b,samples

def argv(y,k):return [str(PY),'-B','-u',str(own(y)/'build_expected.py')]if k=='expected'else[str(PY),'-B','-u',str(H/'recover.py'),k,y]

def native(y,k):
 d=H/'years'/y/'native'/task(y);l=doc(d/(k+'.launch.json'));e=doc(d/(k+'.exit.json'));need(l['argv']==argv(y,k) and l['rss_cap']==1<<30 and e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid'] and e['identity']==l['identity'] and e['peak_sampled_rss']<=1<<30,'EXACT_EXPECTED_NATIVE0');return dict(launch=pin(d/(k+'.launch.json')),exit=pin(d/(k+'.exit.json')))

def adopted(y):
 r,b,samples=scope(y);g=doc(own(y)/'GOLD_READY.json');candidate=doc(own(y)/'EXPECTED_CANDIDATE.json');n={k:native(y,k)for k in ['expected','promotion']};need(g['independent_launch']==n['expected']['launch'] and g['independent_exit']==n['expected']['exit'] and g['request']==pin(own(y)/'REQUEST.json') and g['sample_plan']==pin(own(y)/'PRESPECIFIED_SAMPLES.json') and g['input_capsule']==pin(own(y)/'shared_market/INPUT_READY.json') and g['input_qa']==pin(own(y)/'INPUT_QA.json'),'GOLD_ACTUAL_SCOPE_NATIVE_INPUT_SOURCE')
 need(g['sample_count']==len(g['values'])==samples['sample_count'] and {tuple(x['key'])for x in g['values']}=={tuple(x['key'])for x in samples['samples']} and g['values']==candidate['values'] and g['finite_arithmetic_cases']==0,'ORIGINAL_GOLD_FULL_SAMPLE_SET_NO_UNVERIFIED_FINITE');return dict(year=y,status='ORIGINAL_EXPECTED_PROMOTION_NATIVE0_NOT_FACTOR',gold=pin(own(y)/'GOLD_READY.json'),candidate=pin(own(y)/'EXPECTED_CANDIDATE.json'),sample_count=g['sample_count'],planned_keys=samples['full_output_keys'],native=n,input=input_ready(y),factor_calls=0,formal_credit=0)

def dispatch(k,y):
 verify_release();need(y in YEARS and k=='promotion','PROMOTION_ONLY_NO_FACTOR_OR_INPUT');need(input_ready(y)is not None,'INPUT_NOT_READY');scope(y);entry=E.load(P/'entry.py','_original_ns1_promotion_'+y);d=H/'years'/y/'native'/task(y);native(y,'expected');return entry.promote_expected(own(y),pin(d/'expected.launch.json'),pin(d/'expected.exit.json'))

def run_year(y,deadline):
 wait_input(y,deadline);scope(y);root=H/'years'/y;receipt=root/'ACCEPTED_EXPECTED.json'
 if receipt.exists():
  result=adopted(y);need(doc(receipt)==result,'COMPLETED_EXPECTED_DRIFT');return pin(receipt)
 # Rebuild missing receipt only after both actual owned native phases already succeeded.
 if (own(y)/'GOLD_READY.json').exists():return atomic(receipt,adopted(y))
 # No partial phase is retried.
 need(not(root/'native').exists() and not(own(y)/'EXPECTED_CANDIDATE.json').exists() and not(own(y)/'GOLD_READY.json').exists(),'PARTIAL_OR_UNBOUND_PRIOR_EXPECTED_NO_RETRY')
 root.mkdir(parents=True,exist_ok=True);sup=phase_supervisor(G/'fiscal_partial_recovery/supervise.py');sup.HERE=root
 for k in ['expected','promotion']:sup.EXACT_ARGV=argv(y,k);sup.phase(task(y),k);native(y,k)
 result=adopted(y);return atomic(receipt,result)

def preflight():
 verify_release();plan=doc(H/'PLAN.json');need(plan['years']==list(YEARS),'FIXED11_YEAR_ORDER');binding=doc(H/'INPUT_OWNER_BINDING.json');need(doc(Q/'ROOT_DISPATCH.json')==binding['dispatch'],'FROZEN_ACTUAL_INPUT_DISPATCH');input_failure();ready=[]
 for y in YEARS:
  E.geometry(y)
  if input_ready(y):scope(y);ready.append(y)
 return dict(status='STATIC_EXPECTED11_QUEUE_NOT_ORACLE_PASS',ready_input_years=ready,input_owner_live=owner_live(binding),current_children=child_snapshot(binding),oracle_calls=0,factor_calls=0,formal_credit=0)

def main():
 need(sys.argv[1:]in [['preflight'],['run']],'EXPLICIT_QUEUE_PREFLIGHT_OR_RUN');p=preflight()
 if sys.argv[1]=='preflight':print(json.dumps(p));return
 with(H/'queue.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);need(not(H/'FAILED.json').exists(),'FAILED_QUEUE_NO_AUTO_RETRY');deadline=time.monotonic()+24*3600;done=[]
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  try:
   for y in YEARS:need(time.monotonic()<deadline,'WHOLE_QUEUE_BOUNDED_TIME');done.append(run_year(y,deadline))
   result=dict(status='ALL11_INDEPENDENT_EXPECTED_PROMOTION_NATIVE0_WAIT_ROOT_NOT_FACTOR',years=done,factor_calls=0,formal_credit=0)
   if(H/'TERMINAL.json').exists():need(doc(H/'TERMINAL.json')==result,'TERMINAL_REPLAY_DRIFT')
   else:atomic(H/'TERMINAL.json',result)
  except BaseException as e:atomic(H/'FAILED.json',dict(error=repr(e),completed=done,retry=False,factor_calls=0,formal_credit=0));raise
if __name__=='__main__':main()
