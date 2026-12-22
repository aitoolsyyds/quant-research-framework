"""2012-only global-parameter binding of frozen segment runner; no new math/framework."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import importlib.util,json,sys,os,fcntl,time
H=Path(__file__).absolute().parent;G=H.parent;PLAN=G/'cross26_2012_bucket00_segments_v2';ADAPTER=G/'cross26_2012_segment_planner_candidate_v2'

def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
A=load(G/'cross26_2012_expected_segment_plan_candidate_v1/controller.py','_frozen2012_job_input');C=A.C
pin,checked,doc,need=A.pin,A.checked,A.doc,A.need
make_validation=C.make_validation
validated_job=C.validated_job
segment_invocation=C.segment_invocation
full_collect_plan=C.full_collect_plan
run_segments=FunctionType(C.run_segments.__code__,C.run_segments.__globals__|dict(H=H,original=SimpleNamespace(job=A.job),make_validation=make_validation,validated_job=validated_job,segment_invocation=segment_invocation))
supervisor_factory=FunctionType(C.supervisor_factory.__code__,C.supervisor_factory.__globals__|dict(H=H))

def save(p,r):
 p.parent.mkdir(parents=True,exist_ok=True)
 with p.open('x')as f:json.dump(r,f,ensure_ascii=False,indent=2)
 return pin(p)

def verify_release():
 for ref in doc(pin(H/'RELEASE.json'))['pins']:checked(ref)


def selection_contract(selection,q):
 need(selection['candidate_release']==pin(H/'RELEASE.json') and selection['scope']==q['scope']==A.SCOPE and selection['scope_queue']==pin(PLAN/'QUEUE.json'),'EXACT2012_ONLY_SELECTION_AND_QUEUE')
 need(q['input_provenance_kind']=='ORIGINAL_NATIVE_YEAR_INPUT' and q['same_year_hardlink_reuse'] is False and 'year_input_reuse'not in q and q['validated_prefix_groups']==[] and q['original_failed_prefix_reused'] is False,'ACTUAL_NATIVE_INPUT_NO_FAKE_REUSE_OR_PREFIX')
 need(q['input_source_binding']==pin(ADAPTER/'INPUT_SOURCE_BINDING.json') and q['keys']==A.job(A.SCOPE)['keys'] and q['full_output_endpoints']==250,'EXACT_ORIGINAL2012_INPUT_AND_TARGET_AXIS')
 gold=doc(q['gold']);need(q['sample_count']==len(gold['values'])==gold['sample_count'],'ACTUAL_GOLD_COUNT')
 need(selection['allowed_segments'] and selection['allowed_segments']==[j['id']for j in q['jobs'][:len(selection['allowed_segments'])]],'ROOT_CONTIGUOUS_ORIGINAL_SEGMENT_SELECTION')
 adoption=doc(pin(ADAPTER/'ROOT_METADATA_PLANNER_ACCEPTANCE.json'));need(adoption['status']=='ROOT_NATIVE_INPUT_PROVENANCE_FIX_AND_ACTUAL16_PLANS_ADOPTED_NOT_FACTOR' and adoption['queue']==selection['scope_queue'] and adoption['release']==pin(ADAPTER/'RELEASE.json'),'ROOT_ACTUAL_METADATA_ADOPTION')
 return q


def main():
 need(len(sys.argv)==2,'EXACT_ROOT_SELECTION_REF_CLI_NO_AUTOMATIC_FACTOR')
 verify_release();wrapper=Path(sys.argv[1]);need(wrapper.is_absolute() and not wrapper.is_symlink() and wrapper.resolve()==wrapper,'EXACT_SELECTION_WRAPPER')
 ref=json.loads(wrapper.read_text());selection=doc(ref);q=selection_contract(selection,doc(selection['scope_queue']))
 with(H/'scope.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  sup=supervisor_factory(G/'fiscal_partial_recovery/supervise.py')
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  attempt=H/'attempts'/str(time.time_ns());attempt.mkdir(parents=True)
  save(attempt/'STARTED.json',dict(pid=os.getpid(),identity=sup.process_identity(os.getpid()),selection=ref,selection_ref_file=pin(wrapper),scope_queue=selection['scope_queue'],scope=A.SCOPE,candidate_release=pin(H/'RELEASE.json'),runtime_argv=sys.orig_argv,formal_credit=0))
  try:result=run_segments(selection,sup);save(attempt/'TERMINAL.json',result)
  except BaseException as e:save(attempt/'FAILED.json',dict(error=repr(e),retry=False,formal_credit=0));raise
if __name__=='__main__':main()
