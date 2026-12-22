"""One13-year lane, thin reuse of original queue and frozen annual execution CLI."""
from pathlib import Path
import ast,json,sys,importlib.util
import collector
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;YEAR=GOAL/'technical_bucket44_remaining_years_v1';SHARED=GOAL/'technical_generic_execution_queue_v1'
sys.path.insert(0,str(SHARED));sp=importlib.util.spec_from_file_location('_future44_reused_queue',SHARED/'run.py');q=importlib.util.module_from_spec(sp);sp.loader.exec_module(q);q.HERE=HERE
need=collector.c.need;pin=collector.c.pin;checked=collector.c.checked

def verify_release():
 for ref in json.loads((HERE/'RELEASE.json').read_bytes())['pins']:checked(ref)
 for ref in json.loads((YEAR/'RELEASE.json').read_bytes())['pins']:checked(ref)
def lane_plan(number):
 need(number==0,'EXACT_FUTURE13_SINGLE_LANE');verify_release();queue=json.loads((HERE/'lane_0/QUEUE.json').read_bytes());need([x['year'] for x in queue['scopes']]==collector.YEARS and queue['scope_count']==13 and queue['keys']==36789352,'EXACT13_YEAR_QUEUE');need(all(x['bucket']==44 and Path(x['write_path'])==YEAR/x['year'] for x in queue['scopes']),'EXACT_EXISTING_YEAR_OWNERS');return queue

def state(item):
 own=Path(item['write_path'])
 if (own/'TERMINAL.json').exists():return 'TERMINAL_REQUIRES_FULL_EVIDENCE'
 if any((own/x).exists() for x in ['native','EXPECTED_READY.json','runs','segments','PRODUCTION_RELEASE.json','writer.lock']):return 'PRIOR_INCOMPLETE_OR_FAILED_YEAR_PRESERVE'
 return 'FRESH_METADATA_ONLY'
def execute_scope(attempt,item,receipt_dir):
 status=state(item);own=Path(item['write_path']);reused=status=='TERMINAL_REQUIRES_FULL_EVIDENCE'
 if status=='PRIOR_INCOMPLETE_OR_FAILED_YEAR_PRESERVE':raise q.ScopeFailure('PRIOR_INCOMPLETE_OR_FAILED_YEAR_NO_AUTOMATIC_RETRY')
 if not reused:q.action(attempt,item,'year')
 result=verified_result(item)
 q.frozen_pass(receipt_dir/'PASSED.json',result);return result|dict(reused_whole_year=reused)

def verified_result(item):
 record,waiting=collector.verify_year(item['year']);need(record is not None and waiting is None,'FULL_YEAR_ARTIFACT_CLOSURE_REQUIRED')
 return dict(scope_id=q.scope_id(item),year=item['year'],bucket=44,keys=item['keys'],samples=record['prespecified_cases'],natives=record['natives'],evidence=record['evidence'],formal_credit=0)

# Exact same subprocess wait/log/identity policy; only argv points to the original annual CLI.
raw=(SHARED/'run.py').read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='action');code=ast.get_source_segment(raw,node);old="argv=[str(GEN.parents[2]/'.venv-qlib/bin/python'),'-B','-u',str(GEN/'run.py'),kind,str(item['bucket']),item['year']]";new="argv=[str(YEAR.parents[2]/'.venv-qlib/bin/python'),'-B','-u',str(YEAR/'run_year.py'),'run',item['year']]";need(code.count(old)==1,'EXACT_YEAR_CLI_ARGV_SITE');code=code.replace(old,new);q.YEAR=YEAR;exec(compile(code,str(SHARED/'run.py')+':annual_cli_argv_only','exec'),vars(q))
q.verify_release=verify_release;q.lane_plan=lane_plan;q.execute_scope=execute_scope;q.verify_scope=verified_result
node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='main');code=ast.get_source_segment(raw,node)
for old,new in [('remaining=480-len(passed)-len(failures)','remaining=13-len(passed)-len(failures)'),('len(passed)==480','len(passed)==13'),('ALL480_LANE_SCOPES_CHECKED_NOT_POSTED','ALL13_FUTURE44_YEARS_CHECKED_NOT_POSTED')]:need(code.count(old)==1,'EXACT_AGGREGATE_SITE');code=code.replace(old,new)
exec(compile(code,str(SHARED/'run.py')+':13year_aggregate_only','exec'),vars(q))

def preflight():
 queue=lane_plan(0);checks=[]
 for item in queue['scopes']:
  own=Path(item['write_path']);scope=json.loads((own/'SCOPE_READY.json').read_bytes());pre=json.loads((own/'PRESPECIFIED_READY.json').read_bytes());target=json.loads((own/'TARGETS.json').read_bytes());job=json.loads((own/'QUEUE.json').read_bytes())['jobs']
  need(scope['year']==pre['year']==target['year']==item['year'] and scope['bucket']==pre['bucket']==target['bucket']==44,'EXACT_YEAR_BUCKET_METADATA');need(scope['component_keys']==target['component_keys']==sum(x['keys'] for x in job)==item['keys'] and pre['sample_cases']==item['sample_cases'] and pre['sample_cases']==4*len(pre['samples']),'EXACT_VARIABLE_CASES_KEYS');need(pre['target_sha256']==target['target_sha256']==collector.c.digest(target['targets']),'EXACT_PREQUOTE_TARGETS');mapping,terminals=collector.c.owners(item['year'],target);need(set(mapping.values())=={own} and terminals==[(own,'YEAR_NATIVE_EXPECTED_PRODUCED_CHECKED_NOT_POSTED')],'REAL_YEAR_OWNER_PATH');need(state(item)=='FRESH_METADATA_ONLY','FUTURE_YEAR_PRIOR_ATTEMPT_PRESERVED_NOT_FRESH');checks.append(dict(year=item['year'],keys=item['keys'],samples=item['sample_cases'],state=state(item)))
 return dict(status='FUTURE44_13YEAR_QUEUE_METADATA_PREFLIGHT_PASSED_NOT_STARTED',scopes=13,keys=36789352,samples=sum(x['samples'] for x in checks),years=checks,existing2012_excluded=True,profile_not_repeated=True,collector_extension_sites=['metadata.year admission','owners.single-root year admission','owners.actual year path','collect_year.expected native phase year admission'],original_native_counts_artifact_state_validation_unchanged=True,actual_year_owner_path=True,expected_native_phase_required=True,original_annual_cli=True,rss_bytes=1<<30,threads=2,production_runs=0,official_write=False)
if __name__=='__main__':
 need(sys.argv[1:] in [['preflight'],['run']],'EXPLICIT_YEAR_QUEUE_ACTION')
 if sys.argv[1:] == ['preflight']:
  value=preflight();q.write(HERE/'lane_0/PREFLIGHT.json',value);print(json.dumps(value))
 else:q.main(0)
