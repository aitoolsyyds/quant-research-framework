"""Exact frozen-plan/direct-entry/native-receipt linkage; no factor math."""
import json
from pathlib import Path
from adapter import pin,checked
HERE=Path(__file__).absolute().parent
PROGRAM=HERE/'pair_validation.py'
RELEASE=HERE/'RELEASE.json'
PYTHON=str(HERE.parents[2]/'.venv-qlib/bin/python')

def need(ok,reason):
 if not ok:raise ValueError(reason)

def doc(ref):return json.loads(checked(ref).read_text())

def program_contract(plan,plan_ref):
 need(plan_ref==pin(checked(plan_ref)),'VALIDATION_PLAN_PIN')
 v=plan['validation_invocation'];need(v['kind']=='DIRECT_CLI','EXACT_VALIDATION_ENTRY_KIND')
 need(v['program']==pin(PROGRAM) and v['release']==pin(RELEASE),'EXACT_VALIDATION_PROGRAM_RELEASE')
 # Release closure is verified independently, not trusted from proof strings.
 for ref in doc(v['release'])['pins']:checked(ref)
 wrapper=Path(v['plan_ref_file']);need(wrapper.is_absolute() and json.loads(wrapper.read_text())==plan_ref,'EXACT_PLAN_REF_WRAPPER')
 target=Path(v['target']);need(target.is_absolute(),'ABSOLUTE_VALIDATION_TARGET')
 argv=[PYTHON,'-B','-u',str(PROGRAM),str(wrapper),str(target)]
 need(v['expected_validation_argv']==argv,'CANONICAL_DIRECT_VALIDATION_ARGV')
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
 need(item['expected_validation_argv']==argv and launch['argv']==argv and proof['validation_argv']==argv,'ACTUAL_CHECK_ARGV')
 need(proof['validation_plan']==plan_ref,'ACTUAL_CHECK_PLAN')
 need(proof['validation_program']==pin(PROGRAM) and proof['validation_release']==pin(RELEASE),'ACTUAL_CHECK_PROGRAM_RELEASE')
 need(Path(item['proof']['path'])==Path(plan['validation_invocation']['target'])/'PAIR_VALIDATION.json','CHECK_OUTPUT_OWNER')
 need(exit['source']=='OWN_SUBPROCESS_WAIT' and exit['native_exit']==0 and exit['reason'] is None and exit['pid']==proof['validation_pid']==launch['pid'] and exit['identity']==launch['identity'] and launch['rss_cap']==1<<30,'ACTUAL_PARTIAL_CHECK_NATIVE0')
 for field in ['kind','scope','request','gold','launch','exit','offsets']:
  need(proof[field]==plan[field],'PROOF_MATCHES_FROZEN_PLAN:'+field)
 if plan['kind']=='FAILED_ORIGINAL_PREFIX':
  need(proof['original_failure_binding']==plan['original_failure_binding'],'PROOF_FAILURE_BINDING')
  failure_contract(plan,doc(plan['launch']),doc(plan['exit']))
 return plan
