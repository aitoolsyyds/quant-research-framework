"""Exact frozen-plan/direct-entry/native-receipt linkage; no factor math."""
import json
from pathlib import Path
from adapter import pin,checked
from runtime_binding import expected_runtime
HERE=Path(__file__).absolute().parent
PROGRAM=HERE/'pair_validation.py'
RELEASE=HERE/'RELEASE.json'
PYTHON=str(HERE.parents[2]/'.venv-qlib/bin/python')

def need(ok,reason):
 if not ok:raise ValueError(reason)

def doc(ref):return json.loads(checked(ref).read_text())

def program_contract(plan,plan_ref):
 need(doc(plan_ref)==plan,'PLAN_ARGUMENT_MATCHES_PINNED_DOCUMENT')
 need(plan_ref==pin(checked(plan_ref)),'VALIDATION_PLAN_PIN')
 v=plan['validation_invocation'];need(v['kind']=='DIRECT_CLI','EXACT_VALIDATION_ENTRY_KIND')
 need(v['program']==pin(PROGRAM) and v['release']==pin(RELEASE),'EXACT_VALIDATION_PROGRAM_RELEASE')
 # Release closure is verified independently, not trusted from proof strings.
 for ref in doc(v['release'])['pins']:checked(ref)
 wrapper=Path(v['plan_ref_file']);need(wrapper.is_absolute() and json.loads(wrapper.read_text())==plan_ref,'EXACT_PLAN_REF_WRAPPER')
 target=Path(v['target']);need(target.is_absolute(),'ABSOLUTE_VALIDATION_TARGET')
 argv=[PYTHON,'-B','-u',str(PROGRAM),str(wrapper),str(target)]
 need(v['expected_validation_argv']==argv,'CANONICAL_DIRECT_VALIDATION_ARGV')
 expected_runtime(argv,v)
 return argv

def failure_contract(plan,launch,exit):
 if plan['kind']!='FAILED_ORIGINAL_PREFIX':return
 b=doc(plan['original_failure_binding']);owner=Path(b['owner_dir']);task=b['task']
 need(b['schema']=='ROOT_ORIGINAL_FAILURE_BINDING_V1' and owner.is_absolute() and type(task) is str and '/' not in task,'FAILURE_BINDING_SCHEMA')
 need(b['scope']==plan['scope'] and b['request']==plan['request'] and b['launch']==plan['launch'] and b['exit']==plan['exit'] and b['owner_failure']==plan['owner_failure'],'FAILURE_BINDING_EXACT_SCOPE_REFS')
 native=owner/'native'/task
 need(Path(plan['launch']['path'])==native/'compute.launch.json' and Path(plan['exit']['path'])==native/'compute.exit.json','FAILURE_NATIVE_OWNER_TASK')
 need(launch['argv']==b['original_argv']==plan['original_argv'] and launch['argv'][-2:]==['compute',task] and Path(launch['argv'][-3])==owner/'recover.py','FAILURE_ORIGINAL_ENTRY_TASK')
 need(launch['pid']==b['pid']==exit['pid'] and launch['identity']==b['identity']==exit['identity'] and exit['native_exit']!=0 and exit['source']=='OWN_SUBPROCESS_WAIT','FAILURE_ACTUAL_NATIVE_IDENTITY')
 failure=doc(plan['owner_failure']);p=Path(plan['owner_failure']['path'])
 need(p in {owner/'TERMINAL_FAILED.json',native/'compute.exit.json'},'FAILURE_DOCUMENT_OWNER')
 need(failure==b['failure_document'],'FAILURE_DOCUMENT_EXACT_CONTENT')
 if p==native/'compute.exit.json':need(failure==exit,'FAILURE_EXIT_DOCUMENT')
 else:need(failure.get('status')==b['failure_status'] and 'FAILED' in failure.get('status',''),'FAILURE_TERMINAL_STATUS')

def collect_receipt(item,proof,exit,launch):
 plan_ref=item['validation_plan'];plan=doc(plan_ref);argv=program_contract(plan,plan_ref)
 need(item['expected_validation_argv']==argv and launch['argv']==argv and proof['validation_argv']==argv and proof['validation_launch_argv']==argv,'ACTUAL_CHECK_ARGV')
 runtime,rb=expected_runtime(argv,plan['validation_invocation'])
 need(proof['validation_runtime_argv']==runtime and proof['validation_runtime_identity']==rb['snapshot'],'ACTUAL_CHECK_RUNTIME_IDENTITY')
 need(proof['validation_plan']==plan_ref,'ACTUAL_CHECK_PLAN')
 need(proof['validation_program']==pin(PROGRAM) and proof['validation_release']==pin(RELEASE),'ACTUAL_CHECK_PROGRAM_RELEASE')
 need(Path(item['proof']['path'])==Path(plan['validation_invocation']['target'])/'PAIR_VALIDATION.json','CHECK_OUTPUT_OWNER')
 need(exit['source']=='OWN_SUBPROCESS_WAIT' and exit['native_exit']==0 and exit['reason'] is None and exit['pid']==proof['validation_pid']==launch['pid'] and exit['identity']==launch['identity'] and launch['rss_cap']==1<<30,'ACTUAL_PARTIAL_CHECK_NATIVE0')
 for field in ['kind','scope','request','gold','launch','exit','offsets']:
  need(proof[field]==plan[field],'PROOF_MATCHES_FROZEN_PLAN:'+field)
 if plan['kind']=='FAILED_ORIGINAL_PREFIX':
  need(proof['original_failure_binding']==plan['original_failure_binding'],'PROOF_FAILURE_BINDING')
  failure_contract(plan,doc(plan['launch']),doc(plan['exit']))
 output_contract(plan,doc(plan['launch']),doc(plan['exit']))
 for field in (['owner_output_binding'] if plan['kind']=='FAILED_ORIGINAL_PREFIX' else ['segment_execution_binding','segment_execution','segment_ready']):
  need(proof[field]==plan[field],'PROOF_OUTPUT_BINDING:'+field)
 return plan

SEGMENT_PROGRAM=HERE/'execution.py'
GOAL=HERE.parent

def segment_invocation(plan,plan_ref):
 need(doc(plan_ref)==plan,'SEGMENT_PLAN_ARGUMENT_MATCHES_PINNED_DOCUMENT')
 v=plan['execution_invocation']
 need(v['kind']=='DIRECT_CLI_SEGMENT' and v['program']==pin(SEGMENT_PROGRAM) and v['release']==pin(RELEASE),'EXACT_SEGMENT_PROGRAM_RELEASE')
 for ref in doc(v['release'])['pins']:checked(ref)
 wrapper=Path(v['plan_ref_file']);target=Path(v['target'])
 need(wrapper.is_absolute() and target.is_absolute() and json.loads(wrapper.read_text())==plan_ref,'SEGMENT_PLAN_REF_TARGET')
 argv=[PYTHON,'-B','-u',str(SEGMENT_PROGRAM),'segment',str(wrapper),str(target)]
 need(v['expected_segment_argv']==argv,'CANONICAL_SEGMENT_ARGV')
 expected_runtime(argv,v)
 return argv

def output_contract(plan,launch,exit):
 out=Path(plan['pair_directory']);need(out.is_absolute(),'ABSOLUTE_PAIR_DIRECTORY')
 if plan['kind']=='FAILED_ORIGINAL_PREFIX':
  f=doc(plan['original_failure_binding']);owner=Path(f['owner_dir']);bucket=plan['scope']['bucket'];year=str(plan['scope']['year'])
  if owner.parent==GOAL/'cross26_2010_execution_v1' and owner.name in {f'lane_{i}' for i in range(8)} and year=='2010':expected=owner/'outputs'/f'bucket_{bucket:02d}';expected_task=f'cross26.{bucket:02d}.2010'
  elif owner==GOAL/'cross26_2011_production_execution_v1' and year=='2011' and bucket==0:expected=GOAL/'cross26_remaining_years_preparation_v1/2011/bucket_00/production_output';expected_task='cross26.2011.bucket00.production'
  else:raise ValueError('SUPPORTED_ORIGINAL_OWNER_OUTPUT_MAPPING')
  need(f['task']==expected_task,'FAILED_SCOPE_EXACT_TASK');need(out==expected,'FAILED_OWNER_EXACT_PAIR_DIRECTORY')
  b=doc(plan['owner_output_binding'])
  for k in ['scope','request','launch','exit','pair_directory']:
   need(b[k]==plan[k],'OWNER_OUTPUT_BINDING:'+k)
  need(b['schema']=='ROOT_ORIGINAL_OWNER_OUTPUT_BINDING_V1' and b['owner_dir']==f['owner_dir'] and b['task']==f['task'] and b['original_failure_binding']==plan['original_failure_binding'],'OWNER_OUTPUT_FAILURE_LINK')
 elif plan['kind']=='NEW_NATIVE_SEGMENT':
  b=doc(plan['segment_execution_binding']);spref=b['segment_plan'];sp=doc(spref);argv=segment_invocation(sp,spref)
  need(b['schema']=='ROOT_SEGMENT_EXECUTION_BINDING_V1' and b['program']==pin(SEGMENT_PROGRAM) and b['release']==pin(RELEASE),'SEGMENT_BINDING_PROGRAM_RELEASE')
  need(launch['argv']==argv and b['expected_segment_argv']==argv and plan['original_argv']==argv,'ACTUAL_SEGMENT_COMPUTE_ARGV')
  need(out==Path(sp['execution_invocation']['target']) and b['pair_directory']==str(out),'SEGMENT_EXACT_PAIR_DIRECTORY')
  for k in ['scope','request','gold','offsets']:need(sp[k]==plan[k] and b[k]==plan[k],'SEGMENT_PLAN_SCOPE:'+k)
  need(Path(plan['segment_ready']['path'])==out/'SEGMENT_READY.json','SEGMENT_READY_OWNER')
  ready=doc(plan['segment_ready']);wanted=[ref for i in plan['offsets'] for ref in plan['pairs'][str(i)]]
  need(ready['files']==wanted and all(Path(ref['path']).parent==out for ref in wanted),'SEGMENT_READY_EXACT_PAIRS')
  side=doc(plan['segment_execution']);need(Path(plan['segment_execution']['path'])==out/'SEGMENT_EXECUTION.json','SEGMENT_EXECUTION_SIDECAR_OWNER')
  runtime,rb=expected_runtime(argv,sp['execution_invocation'])
  need(side['runtime_argv']==runtime and side['runtime_identity']==rb['snapshot'] and side['launch_argv']==argv,'ACTUAL_SEGMENT_RUNTIME_IDENTITY')
  need(side['segment_plan']==spref and side['program']==pin(SEGMENT_PROGRAM) and side['release']==pin(RELEASE) and side['argv']==argv and side['target']==str(out) and side['ready']==plan['segment_ready'] and side['pid']==launch['pid']==exit['pid'],'ACTUAL_SEGMENT_EXECUTION_SIDECAR')
 else:raise ValueError('OUTPUT_EVIDENCE_CATEGORY')
