from pathlib import Path
from types import FunctionType
import importlib.util,json,sys,os
H=Path(__file__).resolve().parent;G=H.parent
bucket=sys.argv[1];assert bucket in ['01','02','03'];H=H/bucket;H.mkdir(exist_ok=False);segment='160_168' if bucket=='01' else '144_152'
s=importlib.util.spec_from_file_location('_original2011controller',G/'cross26_2011_segmented_controller_candidate_v1/controller.py');B=importlib.util.module_from_spec(s);s.loader.exec_module(B)
def save(p,d):return B.save(p,d)
q=B.doc(B.pin(G/f'cross26_2011_bucket{bucket}_segments_v1/QUEUE.json'));job=next(j for j in q['jobs']if j['id']==segment);old=B.doc(B.pin(Path(job['directory'])/'VALIDATION_PLAN.json'));native=B.H/'native'/f'cross26.{bucket}.2011.segment.{segment}'
assert B.doc(B.pin(native/'compute.exit.json'))['native_exit']==0 and B.doc(B.pin(native/'check.exit.json'))['native_exit']==1
assert not(Path(job['directory'])/'COMPLETED.json').exists()
B.verify_release();B.input_gate();assert q['scope']==f'cross26.{bucket}.2011'
wrapper=H/'VALIDATION_PLAN_REF.json';target=H/'validation_output';v=dict(old['validation_invocation']);argv=list(v['expected_validation_argv']);argv[-2:]=[str(wrapper),str(target)];v.update(plan_ref_file=str(wrapper),target=str(target),expected_validation_argv=argv,expected_runtime_argv=[v['expected_runtime_argv'][0]]+argv[1:]);p=old|dict(validation_invocation=v)
assert {k:x for k,x in p.items()if k!='validation_invocation'}=={k:x for k,x in old.items()if k!='validation_invocation'}
ref=save(H/'VALIDATION_PLAN.json',p);save(wrapper,ref)
f=B.supervisor_factory;f=FunctionType(f.__code__,f.__globals__|dict(H=H),f.__name__,f.__defaults__,f.__closure__);sup=f(G/'fiscal_partial_recovery/supervise.py');sup.EXACT_ARGV=argv
for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
task=f'cross26.{bucket}.2011.segment{segment}.recheck';sup.phase(task,'check');d=H/'native'/task;item=dict(proof=B.pin(target/'PAIR_VALIDATION.json'),validation_plan=ref,expected_validation_argv=argv,check_launch=B.pin(d/'check.launch.json'),check_exit=B.pin(d/'check.exit.json'));proof=B.validated_job(q,job,item);save(H/'CHECKED.json',dict(status='ORIGINAL2011_FIXED_SEGMENT_CHECK0_WAIT_ROOT',validated_group=item,keys=proof['keys'],formal_credit=0,original_failed_check=B.pin(native/'check.exit.json')));print('CHECKED',proof['keys'])
