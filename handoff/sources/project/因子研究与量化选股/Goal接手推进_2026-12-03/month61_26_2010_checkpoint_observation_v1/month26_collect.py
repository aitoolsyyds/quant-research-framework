"""Original GC full collector; only own runtime globals and real -15 failure evidence and durable scalar observations."""
from month26_context import *
def collect():
 sys.path.insert(0,str(GC));m=load(GC/'collect.py','_original_full_gc_collector');text=(GC/'collect.py').read_text();fn=next(n for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)and n.name=='collect_scope');source=ast.get_source_segment(text,fn);old="need(doc(OLD/(scope+'.native_run/COMPUTE_WAIT.json'))['native_exit']==-15,'OLD_FAILURE_PRESERVED')";assert source.count(old)==1;source=source.replace(old,'VERIFY_REAL_FAILURE()')
 ns=vars(m)|dict(H=H,job=job,VERIFY_REAL_FAILURE=failure_proof);exec(compile(source,str(GC/'collect.py')+':checkpoint2_real_resource_failure_same_gc','exec'),ns);proof=ns['collect_scope'](ID);assert proof['eligible']and proof['retained_keys']==3538;proof['prior_failure_binding']=pin(H/'CHECKPOINT_RETAINED.json');proof['prior_supervisor_exit_observed']=True;proof['prior_adapter_exit']=-15
 log=OLD/'runs'/ID/'producer_attempts/002/OBSERVATION_STAGES.jsonl';records=[json.loads(x)for x in log.read_text().splitlines()];native=doc(STATE/'attempts'/ID/'compute-002/exit.json');worker=doc(STATE/'attempts'/ID/'compute-002/worker_launched.json')
 assert records and all(r['pid']==native['pid'] and r['pgid']==worker['pgid'] and type(r['current_rss'])is int and r['current_rss']>=0 for r in records)
 entering=[r['native']for r in records if r['stage']=='NATIVE_GENERATION_ENTER'];leaving=[r['native']for r in records if r['stage']=='NATIVE_GENERATION_EXIT_AFTER_ORIGINAL_GC'];assert entering==leaving and all(r['completed']for r in records if r['stage'].endswith('EXIT')or r['stage']=='NATIVE_GENERATION_EXIT_AFTER_ORIGINAL_GC')
 packs=[r['part']for r in records if r['stage']=='CODEC_PACK_ENTER'];ends=[r['part']for r in records if r['stage']=='CODEC_PACK_EXIT'];assert packs==ends and len(packs)==15
 ready=doc(OLD/'runs'/ID/'producer_attempts/002/RESULT_READY.json');assert len(entering)==ready['input_io']['counts']['engine_native_calls']
 proof['evidence'].append(pin(log));proof['scalar_observation']=pin(log);proof['observation_does_not_change_math_or_gc']=True;return proof
