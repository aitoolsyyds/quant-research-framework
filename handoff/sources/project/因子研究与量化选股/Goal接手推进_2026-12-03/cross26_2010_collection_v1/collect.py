"""Read completed Cross26 jobs only; never rerun producer/checker or change queues."""
from pathlib import Path
from hashlib import sha256
from collections import Counter
import json
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;EXEC=GOAL/'cross26_2010_execution_v1';PIPE=GOAL.parent/'本地自动流水线_2026-12-03'

def need(ok,reason):
 if not ok:raise ValueError(reason)
def pin(p):
 h=sha256();size=0
 with p.open('rb') as f:
  for raw in iter(lambda:f.read(2<<20),b''):h.update(raw);size+=len(raw)
 return dict(path=str(p),bytes=size,sha256=h.hexdigest())
def checked(ref):
 p=Path(ref['path']);need(p.is_absolute() and p.resolve()==p,'CANONICAL_PIN');need(pin(p)==ref,'PIN_DRIFT:'+p.name);return p

def validate_documents(job,request,gold,witness,ready,receipt,method,compute,check,launches):
 bucket=job['bucket'];task=f'cross26.{bucket:02d}.2010'
 for kind,exit in [('compute',compute),('check',check)]:
  launch=launches[kind]
  need(type(exit['native_exit']) is int and exit['native_exit']==0 and exit['reason'] is None and exit['source']=='OWN_SUBPROCESS_WAIT','ACTUAL_NATIVE_WAIT_ZERO')
  need(exit['pid']==launch['pid'] and exit['identity']==launch['identity'],'NATIVE_PID_START_IDENTITY')
  need(launch['argv'][-2:]==[kind,task] and launch['rss_cap']==1<<30 and exit['peak_sampled_rss']<=launch['rss_cap'],'EXACT_NATIVE_ARGV_RESOURCE')
 need(ready['native_pid']==compute['pid'],'PRODUCTION_NATIVE_PID')
 scope=request['scope'];need(scope['bucket']==bucket and scope['year']=='2010' and request['endpoint_block']==8,'EXACT_REQUEST_SCOPE')
 need(len(request['sources'])==len({r['source_id'] for r in request['sources']})==26,'EXACT26_SOURCES')
 need(gold['request']==job['request'] and gold['scope']==scope and gold['effects'] is False,'INDEPENDENT_GOLD_SCOPE')
 need(witness['samples']==312 and witness['reference_unknowns_preserved'] is True,'INDEPENDENT_WITNESS_SCOPE')
 need(len(gold['values'])==len({tuple(r['key']) for r in gold['values']})==312,'EXACT312_PRESPECIFIED_CASES')
 need(not any(r['state']=='FINITE' for r in gold['values']),'NO_FINITE_ARITHMETIC_CLAIM')
 need(ready['request']==job['request'] and ready['keys']==job['keys'] and ready['sources']==26 and ready['effects'] is False,'EXACT_READY_SCOPE')
 need(receipt['status']=='passed' and receipt['complete'] is True and receipt['scope']==scope and receipt['full_keys']==job['keys'] and receipt['independent_samples']==312 and receipt['differences']==0 and receipt['effects'] is False,'COMPLETE_ORIGINAL_CHECK')
 need(ready['states']==receipt['states']==method['states'] and sum(ready['states'].values())==job['keys'] and all(type(n) is int and n>=0 for n in ready['states'].values()),'FULL_STATE_COUNTS')
 need(set(ready['states'])<= {'HELD','SOURCE_NULL','FINITE','REJECTED'},'DECLARED_STATES')
 need(method['status']=='EXACT_ORIGINAL_PRODUCER_AND_STREAM_FULL_COMPARE_RETURNED' and method['bucket']==bucket and method['scope']==scope and method['keys']==job['keys'] and method['samples']==312 and method['finite_arithmetic_cases']==0,'EXACT_CHECK_METHOD')
 need(method['request']==job['request'] and method['gold']==job['gold'] and method['all_keys_independent_arithmetic'] is False and method['full_history_complete'] is False and method['formal_posted'] is False and method['efficacy_authorized'] is False and method['effects'] is False,'HONEST_CHECK_BOUNDARY')
 need(method['budget']==dict(output_bytes=256<<20,rss_bytes=1<<30,threads=2,endpoint_block=8),'ACTUAL_EXECUTION_BUDGET')

def verify_job(lane,job):
 bucket=job['bucket'];task=f'cross26.{bucket:02d}.2010';out=lane/'outputs'/f'bucket_{bucket:02d}';native=lane/'native'/task
 required=[native/'compute.exit.json',native/'check.exit.json',out/'RESULT_READY.json',out/'CHECK_RECEIPT.json',out/'CHECK_METHOD.json']
 if not all(p.is_file() for p in required):
  terminal=[]
  for phase in ['compute','check']:
   p=native/(phase+'.exit.json')
   if p.is_file():
    e=json.loads(p.read_bytes())
    if e['native_exit']!=0 or e['reason'] is not None:terminal.append(dict(phase=phase,exit=e['native_exit'],reason=e['reason']))
  return None,dict(task=task,status='FAILED_NOT_ACCEPTED' if terminal else 'WAITING_INCOMPLETE',failures=terminal,missing=[str(p) for p in required if not p.is_file()])
 request=json.loads(checked(job['request']).read_bytes());gold=json.loads(checked(job['gold']).read_bytes());witness=json.loads(checked(job['independent_witness']).read_bytes());checked(job['sample_plan']);checked(job['capsule'])
 for ref in job['native_exits'].values():
  e=json.loads(checked(ref).read_bytes());need(e['native_exit']==0 and e['reason'] is None and e['source']=='OWN_SUBPROCESS_WAIT','INDEPENDENT_PREPARATION_NATIVE_ZERO')
 ready=json.loads((out/'RESULT_READY.json').read_bytes());receipt=json.loads((out/'CHECK_RECEIPT.json').read_bytes());method=json.loads((out/'CHECK_METHOD.json').read_bytes())
 exits={kind:json.loads((native/(kind+'.exit.json')).read_bytes()) for kind in ['compute','check']};launches={kind:json.loads((native/(kind+'.launch.json')).read_bytes()) for kind in ['compute','check']}
 validate_documents(job,request,gold,witness,ready,receipt,method,exits['compute'],exits['check'],launches)
 for kind,launch in launches.items():need(Path(launch['argv'][-3])==lane/'recover.py','EXACT_LANE_RECOVER_ENTRY')
 need(method['compute_exit']==pin(native/'compute.exit.json') and method['production_ready']==pin(out/'RESULT_READY.json') and method['checker_receipt']==pin(out/'CHECK_RECEIPT.json'),'CHECK_METHOD_PRODUCT_EXIT_CLOSURE')
 need(method['original_checker']==pin(PIPE/'other39_cross26/check.py') and method['stream_reader']==pin(GOAL/'cross26_check_stream_v3/stream_trace.py'),'EXACT_FROZEN_CHECKER_STREAM')
 need(len(ready['files'])>0 and len(ready['files'])%2==0,'PART_TRACE_PAIRS')
 seen=set()
 for ref in ready['files']:
  p=checked(ref);need(p.parent==out and str(p) not in seen,'OWNED_UNIQUE_PRODUCT_FILE');seen.add(str(p))
 roots={str(p):pin(p) for p in required+[native/'compute.launch.json',native/'check.launch.json']}
 acceptance=dict(execution_code_release=pin(EXEC/'CODE_RELEASE.json'),input_acceptance=pin(EXEC/'INPUT_ACCEPTANCE.json'),lane_release=pin(lane/'RELEASE.json'),queue=pin(lane/'QUEUE.json'),status='CROSS26_2010_NATIVE_FULL_STRUCTURE_STATE_CLOCK_DAG_AND312_CASES_ACCEPTED',task=task,scope=request['scope'],keys=job['keys'],sources=26,prespecified_state_samples=312,finite_arithmetic_sample_cases=0,states=ready['states'],distinct_rank_nodes=receipt['distinct_rank_nodes'],output_rank_links=receipt['output_rank_links'],artifacts=roots,request=job['request'],gold=job['gold'],independent_witness=job['independent_witness'],sample_plan=job['sample_plan'],product_files=ready['files'],all_keys_independent_arithmetic=False,usable_factors_certified=0,full_reference_pool_confirmed=False,full_history_complete=False,efficacy_authorized=False,effects=False)
 path=HERE/'accepted'/f'{task}.json';path.parent.mkdir(exist_ok=True)
 if path.exists():need(json.loads(path.read_bytes())==acceptance,'ACCEPTANCE_EVIDENCE_DRIFT')
 else:
  with path.open('x') as f:json.dump(acceptance,f,ensure_ascii=False,indent=2)
 return dict(task_id=task,keys=job['keys'],prespecified_cases=312,finite_arithmetic_cases=0,states=ready['states'],evidence=pin(path)),None

def collect():
 release=HERE/'PREPARATION_RELEASE.json'
 if release.exists():
  for ref in json.loads(release.read_bytes())['pins']:checked(ref)
 for ref in json.loads((EXEC/'CODE_RELEASE.json').read_bytes())['pins']:checked(ref)
 acceptance=json.loads((EXEC/'INPUT_ACCEPTANCE.json').read_bytes());jobs={r['bucket']:r for r in acceptance['records']};need(len(jobs)==len(acceptance['records'])==62 and 44 not in jobs,'EXACT62_NEW_SCOPES_NO44_REPLAY')
 records=[];waiting=[];errors=[];assigned=[]
 for lane in sorted(EXEC.glob('lane_*')):
  need(lane.is_dir(),'LANE_DIRECTORY')
  for ref in json.loads((lane/'RELEASE.json').read_bytes())['pins']:checked(ref)
  queue=json.loads((lane/'QUEUE.json').read_bytes())
  for job in queue['jobs']:
   need(job==jobs[job['bucket']],'EXACT_ADOPTED_INPUT_JOB');assigned.append(job['bucket'])
   try:
    record,status=verify_job(lane,job)
    if record:records.append(record)
    else:waiting.append(status)
   except (ValueError,KeyError,OSError,TypeError,AssertionError) as e:errors.append(dict(task=f"cross26.{job['bucket']:02d}.2010",status='EVIDENCE_REJECTED',reason=repr(e)))
 need(len(assigned)==len(set(assigned))==62 and set(assigned)==set(jobs),'EXACT_DISJOINT_EIGHT_QUEUES')
 return dict(status='DETERMINISTIC_COMPLETED_JOB_COLLECTION',verified=records,waiting=waiting,errors=errors,verified_keys=sum(r['keys'] for r in records),finite_arithmetic_cases=0,usable_factors_certified=0,official_write=False)
if __name__=='__main__':
 result=collect();(HERE/'COLLECTED.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(dict(verified=len(result['verified']),keys=result['verified_keys'],waiting=len(result['waiting']),errors=result['errors'],official_write=False)))
