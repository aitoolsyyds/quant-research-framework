"""2012 expected/promotion and metadata segment plans; original functions, no factor entry."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import importlib.util,json,sys,ast,fcntl,os
H=Path(__file__).absolute().parent;G=H.parent;P=G/'cross26_remaining_years_preparation_v1';OWN=P/'2012/bucket_00';INPUT=G/'cross26_2012_input_execution_candidate_v1';V=G/'cross26_block_continuation_candidate_v6';SCOPE='cross26.00.2012';TASK='cross26.2012.bucket00.expected'
sys.path.insert(0,str(V))
from adapter import pin,checked
from pair_validation import doc,need

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
C=load(G/'cross26_2011_segmented_controller_candidate_v1/controller.py','_original_segment_controller_for2012')
prior=load(G/'cross26_2011_expected_execution_v1/recover.py','_original_expected_promote_recover')

def save(p,r):
 p.parent.mkdir(parents=True,exist_ok=True)
 with p.open('x')as f:json.dump(r,f,ensure_ascii=False,indent=2)
 return pin(p)

def job(task):
 need(task in {TASK,SCOPE},'ONLY2012_BUCKET00_EXPECTED_OR_SCOPE')
 rows=doc(pin(P/'FUTURE_PLAN.json'))['scopes'];row=next(x for x in rows if x['year']=='2012' and x['bucket']==0)
 need(row['scope_id']==SCOPE and Path(row['new_owner'])==OWN and row['global_input_gaps']==[],'EXACT_ORIGINAL_FUTURE_SCOPE')
 return dict(scope=SCOPE,year='2012',bucket=0,keys=row['keys'],owner=str(OWN))

def verify_release():
 for ref in doc(pin(H/'RELEASE.json'))['pins']:checked(ref)

phase_argv=FunctionType(C.original.argv.__code__,C.original.argv.__globals__|dict(H=H,job=job))
phase_outputs_original=FunctionType(C.original.phase_outputs.__code__,C.original.phase_outputs.__globals__|dict(H=H,job=job))
promote=FunctionType(prior.promote.__code__,prior.promote.__globals__|dict(H=H,OWN=OWN,TASK=TASK))
supervisor_factory=FunctionType(C.supervisor_factory.__code__,C.supervisor_factory.__globals__|dict(H=H))


def verify_input():
 binding=doc(pin(H/'INPUT_BINDING.json'));need(binding['scope']==SCOPE,'EXACT2012_INPUT_EVIDENCE_BINDING')
 for ref in binding['pins']:checked(ref)
 qa=doc(binding['input_qa']);cp=doc(binding['capsule']);r=doc(binding['request']);b=doc(binding['metadata_binding'])
 need(qa['capsule']==binding['capsule'] and cp['request']==binding['request'] and cp['model']==r['input'] and cp['shape']==b['shape']==[2507,501,5] and cp['native_columns']==b['native_columns'] and b['reference_candidate_axis']==21052,'EXACT_REUSED_YEAR_INPUT')
 for phase in ['prepare','input_qa']:
  e=doc(binding['native'][phase]['exit']);l=doc(binding['native'][phase]['launch']);need(e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None and e['pid']==l['pid'] and e['identity']==l['identity'] and l['argv'][-3:]==[str(INPUT/'recover.py'),phase,'cross26.2012.bucket00.input'] and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30,'REAL_REUSED_INPUT_NATIVE_IDENTITY')
 need(doc(binding['terminal'])['status']=='ORIGINAL2012_PREPARE_AND_ARRAY_QA_NATIVE0_WAIT_ROOT_NOT_FACTOR_PASS','INPUT_ACTUAL_TERMINAL')
 return r,b


def preflight():
 verify_release();r,b=verify_input();samples=doc(pin(OWN/'PRESPECIFIED_SAMPLES.json'));need(len(samples['samples'])==samples['sample_count'] and samples['full_output_keys']==job(SCOPE)['keys'],'ACTUAL_ORIGINAL_SAMPLE_AXIS')
 need(not any((OWN/n).exists()for n in ['EXPECTED_CANDIDATE.json','GOLD_READY.json','production_output']) and not(H/'native').exists(),'FRESH_EXPECTED_ONLY_NO_AUTO_RETRY')
 return dict(status='2012_EXPECTED_PROMOTION_PREFLIGHT_ONLY',scope=r['scope'],sample_count=samples['sample_count'],planned_keys=samples['full_output_keys'],input_reused=True,prepare_calls=0,raw_quote_reads=0,factor_calls=0,formal_credit=0)


def dispatch(kind,task):
 need(kind=='promotion' and task==TASK,'PROMOTION_ONLY_NO_PREPARE_OR_FACTOR');verify_release();verify_input();return promote(task)


def planner_function():
 """Compile existing planner with only its source-basis metadata pointer changed."""
 facade=SimpleNamespace(job=job,entry=C.original.entry)
 raw=Path(C.__file__).read_text();fn=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='segment_plans');changes=[]
 class Basis(ast.NodeTransformer):
  def visit_Constant(self,node):
   if node.value=='cross26_2011_failed_prefix_validation_plan_v3/PLAN.json':changes.append(node.value);return ast.copy_location(ast.Constant(H.name+'/SOURCE_BASIS_PLAN.json'),node)
   return node
 fn=Basis().visit(fn);need(len(changes)==1,'ONE_HISTORICAL_SOURCE_BASIS_POINTER_ONLY');ast.fix_missing_locations(fn)
 ns=vars(C)|dict(H=H,original=facade,verify_release=verify_release);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(C.__file__)+':2012_source_basis_only','exec'),ns)
 return ns['segment_plans']

def segment_plans(target):
 verify_release();verify_input();return planner_function()(SCOPE,Path(target))


def main():
 args=sys.argv[1:]
 if args==['preflight']:print(json.dumps(preflight(),ensure_ascii=False));return
 if len(args)==2 and args[0]=='plans':print(json.dumps(segment_plans(args[1]),ensure_ascii=False));return
 need(args==['run'],'ONLY_ROOT_EXPECTED_PROMOTION_OR_PLANS_NO_FACTOR');preflight()
 with(H/'expected.lock').open('x')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);sup=supervisor_factory(G/'fiscal_partial_recovery/supervise.py')
  for key in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[key]='2'
  for phase in ['expected','promotion']:
   sup.EXACT_ARGV=phase_argv(TASK,phase);sup.phase(TASK,phase);C.original.native(H/'native'/TASK,phase,phase_argv(TASK,phase));phase_outputs_original(TASK,phase)
  gold=doc(pin(OWN/'GOLD_READY.json'));evidence=[]
  for phase in ['expected','promotion']:evidence+=phase_outputs_original(TASK,phase)+[pin(H/'native'/TASK/(phase+'.launch.json')),pin(H/'native'/TASK/(phase+'.exit.json'))]
  save(H/'prepared'/(SCOPE+'.json'),dict(scope=SCOPE,planned_keys=job(SCOPE)['keys'],sample_count=gold['sample_count'],evidence=evidence,input_reused=True,prepare_calls=0,factor_calls=0))
  save(H/'TERMINAL.json',dict(status='ORIGINAL2012_EXPECTED_PROMOTION_NATIVE0_NOT_FACTOR_PASS',formal_credit=0))
if __name__=='__main__':main()
