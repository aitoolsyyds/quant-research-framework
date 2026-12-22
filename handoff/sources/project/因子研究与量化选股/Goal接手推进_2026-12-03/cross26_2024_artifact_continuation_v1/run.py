from pathlib import Path
from types import FunctionType
import importlib.util,json,sys,fcntl,os,time,ast
H=Path(__file__).resolve().parent;G=H.parent
s=importlib.util.spec_from_file_location('_original2012_continuation',G/'cross26_2024_segmented_candidate_v1/binding.py');B=importlib.util.module_from_spec(s);s.loader.exec_module(B)
A=G/'cross26_2024_segment048_orphan_artifact_check_v2';SID='048_056'
def pin(p):return B.pin(p)
def save(p,x):return B.C.save(p,x)
def admission():
 B.verify_release();selection=B.doc(pin(B.H/'ROOT_FULL_SELECTION.json'));q=B.doc(selection['scope_queue']);B.job(q['scope']);assert sys.modules.get('binding',B)is B;sys.modules['binding']=B;R=B.load(B.H/'runner.py','_original_ns2_selection');R.selection(selection);j=next(x for x in q['jobs']if x['id']==SID);d=B.doc(pin(A/'ARTIFACT_CHECK.json'));root=B.doc(pin(G/'ROOT_CROSS_NS2_TWO_ORPHAN_ARTIFACT_ADOPTION.json'));n=A/'native/cross26.00.2024.segment048.orphan.artifact';e=B.doc(pin(n/'check.exit.json'));l=B.doc(pin(n/'check.launch.json'));B.checked(d['report']);report=B.doc(d['report']);sp=B.doc(j['plan'])
 assert root['status']=='ROOT_NS2_ORPHAN_ARTIFACT_ORIGINAL_COMPARISONS_ADOPTED_NOT_ORIGINAL_COMPUTE_SUCCESS' and any(x['year']=='2024' and x['artifact']==str(A/'ARTIFACT_CHECK.json') and x['keys']==d['keys'] and x['samples']==d['independent_samples']for x in root['records']) and d['original_exit']is None
 assert e['native_exit']==0 and e['source']=='OWN_SUBPROCESS_WAIT' and e['pid']==l['pid']==d['pid'] and e['identity']==l['identity'] and report['differences']==0 and d['keys']==j['expected_keys'] and d['independent_samples']==j['sample_count'] and d['segment_plan']==j['plan']
 launch=B.doc(d['original_launch']);sys.path.insert(0,str(G.parent/'本地自动流水线_2026-12-03/scheduler_v2'));from processes import process_identity
 assert process_identity(launch['pid'])is None and not(Path(d['original_launch']['path']).with_name('compute.exit.json')).exists()
 ready=B.doc(d['segment_ready']);assert ready['files']==d['files'] and ready['offsets']==sp['offsets'] and ready['request']==sp['request'] and ready['native_pid']==launch['pid'];assert launch['argv']==B.R.segment_invocation(sp,j['plan'])
 for r in d['files']+sp['source_pins']:B.checked(r)
 return selection,q,j,d

def main():
 assert sys.argv[1:]in [['preflight'],['run']];selection,q,j,d=admission()
 if sys.argv[1]=='preflight':print('EXACT_ORPHAN_ARTIFACT_CHECK0_ADOPTED_FOR_SKIP_NOT_COMPUTE0');return
 with(B.H/'scope.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  proof=dict(kind='ROOT_ADOPTED_ORPHAN_ARTIFACT_ORIGINAL_EXIT_UNKNOWN',original_compute_exit=None,artifact=pin(A/'ARTIFACT_CHECK.json'),root_adoption=pin(G/'ROOT_CROSS_NS2_TWO_ORPHAN_ARTIFACT_ADOPTION.json'),pairs=d['files'],partial_check=d['report'],offsets=j['offsets'],keys=d['keys'],scope=q['scope'],request=q['request'],gold=q['gold'],full_output_endpoints=q['full_output_endpoints'],formal_credit=0)
  pf=H/'ORPHAN_ARTIFACT_PROOF.json';done=H/'ORPHAN_ARTIFACT_COMPLETED.json'
  if not pf.exists():save(pf,proof)
  assert B.doc(pin(pf))==proof
  item=dict(proof=pin(pf),provenance_category='ROOT_ADOPTED_ORPHAN_ARTIFACT_EXIT_UNKNOWN')
  if not done.exists():save(done,dict(status='ARTIFACT_INDEPENDENT_CHECK0_ADOPTED_ORIGINAL_EXIT_UNKNOWN',validated_group=item))
  def validated(q_,job,value):
   if job['id']==SID:
    assert value==item and q_==q;admission();return proof
   return B.validated_job(q_,job,value)
  original=B.run_segments;source=ast.get_source_segment(Path(G/'cross26_2011_segmented_controller_candidate_v1/controller.py').read_text(),next(x for x in ast.parse(Path(G/'cross26_2011_segmented_controller_candidate_v1/controller.py').read_text()).body if isinstance(x,ast.FunctionDef)and x.name=='run_segments'));old="done=owner/'COMPLETED.json'";new="done=ORPHAN_DONE if job['id']==ORPHAN_ID else owner/'COMPLETED.json'";assert source.count(old)==1;changed=source.replace(old,new);assert ast.dump(ast.parse(changed.replace(new,old)),include_attributes=False)==ast.dump(ast.parse(source),include_attributes=False)
  ns=original.__globals__|dict(validated_job=validated,ORPHAN_DONE=done,ORPHAN_ID=SID);exec(compile(changed,'original_run_segments:one_explicit_artifact_marker','exec'),ns)
  sup=B.supervisor_factory(G/'fiscal_partial_recovery/supervise.py')
  original_phase=sup.phase
  def phase(task,kind):
   if kind=='check':
    argv=sup.EXACT_ARGV;assert argv[3]==str(B.H/'pair_validation.py');ref=B.doc(pin(Path(argv[-2])));vp=B.doc(ref);B.R.program_contract(vp,ref);target=Path(argv[-1]);assert target==Path(vp['validation_invocation']['target']);target.mkdir(exist_ok=False)
   return original_phase(task,kind)
  sup.phase=phase
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  save(H/'STARTED.json',dict(pid=os.getpid(),identity=sup.process_identity(os.getpid()),source_program=pin(Path(__file__)),selection=pin(B.H/'ROOT_FULL_SELECTION.json'),orphan_proof=pin(pf),runtime_argv=sys.orig_argv))
  try:r=ns['run_segments'](selection,sup);save(H/'TERMINAL.json',r)
  except BaseException as e:save(H/'FAILED.json',dict(error=repr(e),original_failures_preserved=True));raise
if __name__=='__main__':main()
