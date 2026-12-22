"""Serial thin reuse of original native supervisor; no formula or scheduler rewrite."""
from pathlib import Path
import ast,json,os,sys,fcntl,importlib.util
H=Path(__file__).absolute().parent;G=H.parent;V=G/'cross26_block_continuation_candidate_v6'
sys.path.insert(0,str(V))
from adapter import checked,pin
from pair_validation import doc,need
from receipts import collect_receipt,segment_invocation
from runtime_binding import expected_runtime

def save(p,data):
 with p.open('x') as f:json.dump(data,f,ensure_ascii=False,indent=2)

def phase_supervisor(source):
 sp=importlib.util.spec_from_file_location('_original_cross26_segment_supervisor',source);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);m.HERE=H
 raw=source.read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,fn)
 replacements={"cap=(3 if kind=='compute' else 2)*(1<<30)":'cap=1<<30',"command=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(HERE/'recover.py'),kind,task]":'command=EXACT_ARGV'}
 for old,new in replacements.items():need(code.count(old)==1,'EXACT_SUPERVISOR_EDIT');code=code.replace(old,new)
 exec(compile(code,str(source)+':exact_serial_direct_cli','exec'),vars(m));return m

def read_native(task,kind):
 d=H/'native'/task
 return pin(d/(kind+'.launch.json')),pin(d/(kind+'.exit.json'))

def prefix_gate(release,q):
 a=doc(release['prefix_adoption']);need(a['status']=='ROOT_FAILED_PREFIX16_BLOCKS_INHERITABLE_PARTIAL_STATE_CHECK_ADOPTED_NOT_FULL_SCOPE','ROOT_PREFIX_ADOPTION_STATUS')
 item=a['validation'];proof=doc(item['proof']);collect_receipt(item,proof,doc(item['check_exit']),doc(item['check_launch']))
 need(proof['kind']=='FAILED_ORIGINAL_PREFIX' and proof['offsets']==q['prefix_offsets'] and proof['request']==q['request'] and proof['gold']==q['gold'] and proof['full_year_pass'] is False,'EXACT_FAILED_PREFIX_ADOPTED')
 return item

def make_validation(job,compute_launch,compute_exit):
 sp=doc(job['plan']);owner=Path(job['directory']);out=Path(sp['execution_invocation']['target']);readyref=pin(out/'SEGMENT_READY.json');side=pin(out/'SEGMENT_EXECUTION.json');ready=doc(readyref);launch=doc(compute_launch);exit=doc(compute_exit)
 need(exit['source']=='OWN_SUBPROCESS_WAIT' and exit['native_exit']==0 and exit['reason'] is None and exit['pid']==ready['native_pid']==launch['pid'] and exit['identity']==launch['identity'],'COMPUTE_NATIVE0_IDENTITY')
 need(ready['request']==sp['request'] and ready['offsets']==sp['offsets'],'SEGMENT_READY_SCOPE')
 need(launch['argv']==segment_invocation(sp,job['plan']),'ACTUAL_COMPUTE_ARGV')
 pairs={str(i):[pin(out/f'part{i:03d}.jsonl.gz'),pin(out/f'ranks{i:03d}.json.gz')] for i in sp['offsets']}
 need(ready['files']==[ref for i in sp['offsets'] for ref in pairs[str(i)]],'EXACT_READY_PAIRS')
 bpath=owner/'SEGMENT_EXECUTION_BINDING.json';binding=dict(schema='ROOT_SEGMENT_EXECUTION_BINDING_V1',program=pin(V/'execution.py'),release=pin(V/'RELEASE.json'),segment_plan=job['plan'],expected_segment_argv=sp['execution_invocation']['expected_segment_argv'],pair_directory=str(out),**{k:sp[k] for k in ['scope','request','gold','offsets']});save(bpath,binding)
 target=owner/'validation_output';wrapper=owner/'VALIDATION_PLAN_REF.json';argv=[sp['execution_invocation']['expected_segment_argv'][0],'-B','-u',str(V/'pair_validation.py'),str(wrapper),str(target)]
 inv=dict(kind='DIRECT_CLI',program=pin(V/'pair_validation.py'),release=pin(V/'RELEASE.json'),plan_ref_file=str(wrapper),target=str(target),expected_validation_argv=argv,runtime_binding=sp['execution_invocation']['runtime_binding'],expected_runtime_argv=[sp['execution_invocation']['expected_runtime_argv'][0]]+argv[1:])
 vp=dict(kind='NEW_NATIVE_SEGMENT',source_pins=sp['source_pins']+[job['plan'],compute_launch,compute_exit,readyref,side,pin(bpath)],shared_manifest=sp['shared_manifest'],original_input_closure=sp['original_input_closure'],original_argv=argv,launch=compute_launch,exit=compute_exit,segment_ready=readyref,segment_execution=side,segment_execution_binding=pin(bpath),pair_directory=str(out),pairs=pairs,validation_invocation=inv,**{k:sp[k] for k in ['scope','request','gold','offsets']})
 vp['original_argv']=sp['execution_invocation']['expected_segment_argv'];planpath=owner/'VALIDATION_PLAN.json';save(planpath,vp);ref=pin(planpath);save(wrapper,ref)
 return ref,argv

def validate_completed(job,item):
 proof=doc(item['proof']);collect_receipt(item,proof,doc(item['check_exit']),doc(item['check_launch']))
 sp=doc(job['plan']);need(proof['offsets']==sp['offsets'] and proof['kind']=='NEW_NATIVE_SEGMENT' and proof['request']==sp['request'] and proof['keys']==job['expected_keys'] and proof['full_output_endpoints']==252,'COMPLETED_EXACT_JOB')
 receipt=doc(proof['partial_check']);need(receipt['independent_samples']==job['sample_count'] and receipt['complete'] is False,'COMPLETED_FIXED_SAMPLES');return proof

def main():
 release=doc(json.loads((H/'ROOT_EXECUTION_RELEASE_REF.json').read_text()))
 need(release['driver_release']==pin(H/'RELEASE.json'),'ROOT_DRIVER_RELEASE_PIN')
 for ref in doc(release['driver_release'])['pins']:checked(ref)
 need(release['queue']==pin(H/'QUEUE.json'),'EXACT_FROZEN_QUEUE');q=doc(release['queue']);need(release['prefix_adoption']==q['prefix_adoption'],'EXACT_ROOT_PREFIX_RECEIPT');prefix=prefix_gate(release,q);names=release['allowed_segments'];need(names and names==[j['id'] for j in q['jobs'][:len(names)]],'ROOT_EXPLICIT_CONTIGUOUS_SEGMENT_SELECTION')
 supervisor=phase_supervisor(checked(q['supervisor']));completed=[]
 with (H/'supervisor.lock').open('a') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  save(H/f'DRIVER_STARTED_{os.getpid()}.json',dict(pid=os.getpid(),identity=supervisor.process_identity(os.getpid()),runtime_argv=sys.orig_argv,root_execution_release=pin(Path(json.loads((H/'ROOT_EXECUTION_RELEASE_REF.json').read_text())['path'])),formal_credit=0))
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  try:
   for job in q['jobs'][:len(names)]:
    path=Path(job['directory']);done=path/'COMPLETED.json';task='cross26.2011.bucket00.segment.'+job['id']
    if done.exists():
     item=doc(pin(done))['validated_group'];validate_completed(job,item);completed.append(item);continue
    need(not (H/'native'/task).exists() and not Path(doc(job['plan'])['execution_invocation']['target']).exists(),'NO_RETRY_PARTIAL_OR_PRIOR_NATIVE')
    plan=doc(job['plan']);supervisor.EXACT_ARGV=segment_invocation(plan,job['plan']);supervisor.phase(task,'compute')
    launch,exit=read_native(task,'compute')
    from execution import full_scope_output_budget
    existing_files=list(doc(prefix['proof'])['pairs'])
    for previous in completed:existing_files.extend(doc(previous['proof'])['pairs'])
    new_ready=doc(pin(Path(plan['execution_invocation']['target'])/'SEGMENT_READY.json'))
    full_scope_output_budget(doc(plan['request']),existing_files+new_ready['files'])
    validation_ref,argv=make_validation(job,launch,exit)
    supervisor.EXACT_ARGV=argv;supervisor.phase(task,'check');checklaunch,checkexit=read_native(task,'check')
    vp=doc(validation_ref);item=dict(proof=pin(Path(vp['validation_invocation']['target'])/'PAIR_VALIDATION.json'),validation_plan=validation_ref,expected_validation_argv=argv,check_launch=checklaunch,check_exit=checkexit)
    proof=validate_completed(job,item);save(done,dict(status='SEGMENT_NATIVE_AND_ORIGINAL_PARTIAL_CHECK_PASSED_NOT_FULL_SCOPE',validated_group=item,keys=proof['keys'],formal_credit=0));completed.append(item)
   save(H/f"SELECTION_TERMINAL_{len(names)}.json",dict(status='ROOT_SELECTED_SEGMENTS_NATIVE_CHECKED_NOT_FULL_YEAR_OR_POST',prefix_group=prefix,completed=completed,full_year_checked=False,formal_credit=0))
  except BaseException as e:save(H/f'FAILED_{__import__("time").time_ns()}.json',dict(error=repr(e),completed=completed,retry=False,formal_credit=0));raise
if __name__=='__main__':main()
