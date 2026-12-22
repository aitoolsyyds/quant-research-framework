from pathlib import Path
from types import FunctionType
import importlib.util,json,sys,os
H=Path(__file__).resolve().parent;G=H.parent
s=importlib.util.spec_from_file_location('_original2012runner',G/'cross26_2012_runner_candidate_v1/runner.py');B=importlib.util.module_from_spec(s);s.loader.exec_module(B)
def save(p,d):return B.save(p,d)
q=B.doc(B.pin(B.PLAN/'QUEUE.json'));job=next(j for j in q['jobs']if j['id']=='048_056');old=B.doc(B.pin(Path(job['directory'])/'VALIDATION_PLAN.json'));native=B.H/'native'/'cross26.00.2012.segment.048_056'
assert B.doc(B.pin(native/'compute.exit.json'))['native_exit']==0 and B.doc(B.pin(native/'check.exit.json'))['native_exit']==1
assert not(Path(job['directory'])/'COMPLETED.json').exists()
B.verify_release();B.selection_contract(B.doc(B.pin(B.H/'ROOT_FULL_SELECTION.json')),q)
wrapper=H/'VALIDATION_PLAN_REF.json';target=H/'validation_output';v=dict(old['validation_invocation']);argv=list(v['expected_validation_argv']);argv[-2:]=[str(wrapper),str(target)];v.update(plan_ref_file=str(wrapper),target=str(target),expected_validation_argv=argv,expected_runtime_argv=[v['expected_runtime_argv'][0]]+argv[1:]);p=old|dict(validation_invocation=v)
assert {k:x for k,x in p.items()if k!='validation_invocation'}=={k:x for k,x in old.items()if k!='validation_invocation'}
ref=save(H/'VALIDATION_PLAN.json',p);save(wrapper,ref)
f=B.supervisor_factory;f=FunctionType(f.__code__,f.__globals__|dict(H=H),f.__name__,f.__defaults__,f.__closure__);sup=f(G/'fiscal_partial_recovery/supervise.py');sup.EXACT_ARGV=argv
for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
task='cross26.00.2012.segment048.recheck';sup.phase(task,'check');d=H/'native'/task;item=dict(proof=B.pin(target/'PAIR_VALIDATION.json'),validation_plan=ref,expected_validation_argv=argv,check_launch=B.pin(d/'check.launch.json'),check_exit=B.pin(d/'check.exit.json'));proof=B.validated_job(q,job,item);save(H/'CHECKED.json',dict(status='ORIGINAL2012_SEGMENT048_CHECK0_WAIT_ROOT',validated_group=item,keys=proof['keys'],formal_credit=0,original_failed_check=B.pin(native/'check.exit.json')));print('CHECKED',proof['keys'])
