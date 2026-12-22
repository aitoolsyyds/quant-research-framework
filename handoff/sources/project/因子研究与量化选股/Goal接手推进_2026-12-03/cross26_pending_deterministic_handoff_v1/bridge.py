"""One cold full-scope check after the exact original waiter has naturally terminated."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import importlib.util,sys,json,os,ast,gzip
H=Path(__file__).resolve().parent;G=H.parent;PIPE=G.parent/'本地自动流水线_2026-12-03'
SPECS={'2012_00':dict(old=G/'cross26_2012_mixed_full_collection_v1',cont=G/'cross26_2012_artifact_continuation_v1',pid=11554,keys=279162,year='2012',bucket=0),'2024_00':dict(old=G/'cross26_mixed_remaining5_collection_v1/scopes/2024_00',cont=G/'cross26_2024_artifact_continuation_v1',pid=56842,keys=257842,year='2024',bucket=0),'2025_00':dict(old=G/'cross26_mixed_remaining5_collection_v1/scopes/2025_00',cont=G/'cross26_2025_artifact_continuation_v1',pid=56843,keys=240578,year='2025',bucket=0)}
def load(p,name):
 p=Path(p)
 if name in sys.modules:assert Path(sys.modules[name].__file__)==p;return sys.modules[name]
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def api(key):
 assert key in SPECS
 if key=='2012_00':return load(SPECS[key]['old']/'api.py','_pending_exact2012_api')
 m=load(G/'cross26_mixed_remaining5_collection_v1/binding.py','_pending_exact_ns2_binding');return m.bind(SPECS[key]['old'])['api']
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,value):
 with Path(p).open('x')as f:json.dump(value,f,indent=2);f.write('\n')
def process():
 sys.path.insert(0,str(PIPE/'scheduler_v2'));return load(PIPE/'scheduler_v2/processes.py','_pending_exact_processes')
def check_code(a):
 for ref in doc(H/'CODE_RELEASE.json')['pins']:a.checked(ref)
def preflight(key):
 a=api(key);check_code(a);p=a.doc(a.pin(H/'scopes'/key/'PLAN.json'));spec=SPECS[key]
 for ref in p['source_pins']:a.checked(ref)
 assert p['old_wait']['pid']==spec['pid']and Path(p['old_scope'])==spec['old']and Path(p['continuation'])==spec['cont']
 started=a.doc(p['continuation_started']);assert started==p['continuation_started_document']
 original=a.preflight();assert original[4]['keys']==spec['keys']and original[4]['sample_count']==312
 return a,p,original[4]

def owners(key,plan,q,a):
 proc=process();expected=plan['old_wait'];actual=proc.process_identity(expected['pid']);cont=plan['continuation_started_document'];cactual=proc.process_identity(cont['pid'])
 if actual is not None:assert list(actual)==expected['identity'],'OLD_WAIT_PID_IDENTITY_CHANGED_NO_SIGNAL'
 if cactual is not None:assert list(cactual)==cont['identity'],'CONTINUATION_PID_IDENTITY_CHANGED_NO_SIGNAL'
 natives=[]
 for launch in SPECS[key]['old'].glob('native/*/check.launch.json'):
  l=doc(launch);nactual=proc.process_identity(l['pid'])
  if nactual is not None:assert list(nactual)==l['identity'],'OLD_NATIVE_PID_IDENTITY_CHANGED'
  natives.append(dict(launch=str(launch),pid=l['pid'],identity=l['identity'],live=nactual is not None,has_exit=launch.with_name('check.exit.json').exists()))
 return dict(old_wait_live=actual is not None,continuation_live=cactual is not None,continuation_terminal=(SPECS[key]['cont']/'TERMINAL.json').exists(),continuation_failed=(SPECS[key]['cont']/'FAILED.json').exists(),missing_groups=[j['id']for j in q['jobs']if not a.marker(j).exists()],old_native_live=any(x['live']for x in natives),old_natives=natives)
def decision(state):
 if state['continuation_failed']:return 'SOURCE_FAILED'
 if not state['continuation_live']and(state['missing_groups']or not state['continuation_terminal']):return 'SOURCE_GONE_UNCLOSED'
 if state['old_wait_live']or state['continuation_live']or state['old_native_live']or state['missing_groups']or not state['continuation_terminal']:return 'WAIT'
 return 'READY'

def old_artifact(key,a,plan):
 old=SPECS[key]['old'];target=old/'collection'
 if not target.exists():return None
 assert (target/'COMPOSITE_COLLECTION.json').is_file()and(target/'FULL_CHECK.json').is_file(),'OLD_PARTIAL_COLLECTION_PRESERVE_REQUIRES_ROOT_NO_RECOLLECT'
 c=a.doc(a.pin(target/'COMPOSITE_COLLECTION.json'));f=a.doc(c['full_check']);assert c['full_check']==a.pin(target/'FULL_CHECK.json');assert f['status']=='passed'and f['complete']is True and f['full_keys']==SPECS[key]['keys']and f['independent_samples']==312 and f['differences']==0
 launch=old/'native'/a.NATIVE_TASK/'check.launch.json';exitfile=launch.with_name('check.exit.json');l=a.doc(a.pin(launch));assert l['pid']==c['metadata_merge_pid']==c['composite']['metadata_merge_pid']and l['rss_cap']==1<<30
 assert l['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(old/'recover.py'),'check',a.NATIVE_TASK]and process().process_identity(l['pid'])is None
 if exitfile.exists():
  e=a.doc(a.pin(exitfile));assert e['source']=='OWN_SUBPROCESS_WAIT'and e['pid']==l['pid']and e['identity']==l['identity']and type(e['native_exit'])is int;assert e['native_exit']!=0,'EXISTING_NATIVE0_REUSE_DIRECTLY_WITH_ROOT_NO_DUPLICATE_CHECK';exit_ref=a.pin(exitfile);exit_value=e['native_exit']
 else:exit_ref=None;exit_value=None
 for m in c['source_member_mapping']:
  a.checked(m['original']);a.checked(m['merged']);assert m['original']['bytes']==m['merged']['bytes']and m['original']['sha256']==m['merged']['sha256']
 assert [m['merged']for m in c['source_member_mapping']]==c['composite']['files']and c['composite']['request']==plan['request']and c['composite']['shared_manifest']==plan['shared_manifest']and c['composite']['actual_native_provenance']==plan['validated_groups']and c['composite']['keys']==f['full_keys']and c['composite']['states']==f['states']and f['scope']==plan['scope']==c['composite']['output_scope']
 _,_,E=a.services();assert E.full_scope_output_budget(a.doc(plan['request']),c['composite']['files'])==c['annual_output_budget']
 return dict(collection=a.pin(target/'COMPOSITE_COLLECTION.json'),full_check=c['full_check'],launch=a.pin(launch),exit=exit_ref,native_exit=exit_value,exit_observed=exit_ref is not None,metadata_merge_pid=l['pid'])

def admission(key):
 a,p,q=preflight(key);state=owners(key,p,q,a);assert decision(state)=='READY','WAIT_EXACT_OLD_WAIT_CONTINUATION_AND_NATIVE_GONE';ready=a.build_plan();assert ready['status']=='COMPLETE16_MIXED_SOURCE_METADATA_READY_NOT_FULLCHECK';plan=ready['plan'];old=old_artifact(key,a,plan)
 attempts=[]
 for item in state['old_natives']:
  launch=Path(item['launch']);e=launch.with_name('check.exit.json');attempts.append(dict(launch=a.pin(launch),exit=a.pin(e)if e.exists()else None,native_exit=a.doc(a.pin(e))['native_exit']if e.exists()else None,exit_observed=e.exists()))
 logs=[a.pin(x)for x in [SPECS[key]['old']/'ROOT_RUN.log',SPECS[key]['old']/'SOURCE_WAIT_FAILURE.json']if x.exists()]
 return dict(status='ADMITTED_EXISTING_COMPLETE_ARTIFACT_COLDQA'if old else'ADMITTED_FRESH_ORIGINAL_FULL_COLLECTOR',plan=plan,source_ready=ready,old_artifact=old,observed_source_state=state,old_attempt_records=attempts,old_wait_closed_logs=logs,old_wait=p['old_wait'],continuation_started=p['continuation_started'])

def compare_existing(a,plan,c,dest):
 _,_,E=a.services();E.context(plan);sys.path.insert(0,str(PIPE/'other39_cross26'));original=__import__('check');entry=load(G/'cross26_check_stream_v3/check_entry.py','_pending_stream_source');stream=load(G/'cross26_check_stream_v3/stream_trace.py','_pending_stream_trace');out=Path(c['full_check']['path']).parent/'pairs';virtual=dict(path=str(out/'RESULT_READY.json'),bytes=-1,sha256='VIRTUAL_COMPOSITE_METADATA_ONLY');ns=vars(original)|dict(pin=lambda p:virtual if p==out/'RESULT_READY.json'else original.pin(p),doc=lambda ref:c['composite']if ref==virtual else original.doc(ref),STREAM_TRACE=lambda ref,cap:stream.stream_trace(ref,cap,original.read));exec(compile(entry.source_function(a.checked(plan['checker']).read_text()),'<original_pending_full_artifact_compare>','exec'),ns);return ns['compare'](plan['request'],plan['gold'],out,dest/'FULL_CHECK.json')

def check(key):
 a,p,q=preflight(key);dest=H/'scopes'/key;made=a.doc(a.pin(dest/'CHECK_ADMISSION.json'));current=admission(key);assert current==made,'SOURCE_ADMISSION_DRIFT';plan=made['plan'];assert not(dest/'RESULT.json').exists()and not(dest/'collection').exists()and not(dest/'FULL_CHECK.json').exists()
 if made['old_artifact']:
  c=a.doc(made['old_artifact']['collection']);report=compare_existing(a,plan,c,dest);assert a.doc(report)==a.doc(made['old_artifact']['full_check']);collection=made['old_artifact']['collection'];mode='EXISTING_FULL_ARTIFACT_COLD_QA'
 else:
  summary=a.collector()(plan,dest/'collection');report=summary['full_check'];full=a.doc(report);assert summary['composite']['keys']==SPECS[key]['keys']and full['independent_samples']==312 and full['differences']==0;collection=a.pin(dest/'collection/COMPOSITE_COLLECTION.json');mode='FRESH_ORIGINAL_FULL_COLLECTOR'
 full=a.doc(report);assert full['status']=='passed'and full['complete']is True and full['full_keys']==SPECS[key]['keys']and full['independent_samples']==312 and full['differences']==0
 result=dict(status='DETERMINISTIC_PENDING_FULL_CHECK0_PENDING_ROOT',mode=mode,pid=os.getpid(),collection=collection,admission=a.pin(dest/'CHECK_ADMISSION.json'),full_check=report,old_collector=made['old_artifact'],orphan_compute_exit=None,single_native_compute_success_claimed=False,factor_compute_calls=0,formal_posted=False);save(dest/'RESULT.json',result);return result

def phase(key,kind='check',here=None,task=None):
 a=api(key);source=G/'fiscal_partial_recovery/supervise.py';m=a.load(source,'_pending_original_native_supervisor');node=next(n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef)and n.name=='phase');text=ast.get_source_segment(source.read_text(),node);old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert text.count(old)==1;changed=text.replace(old,'cap=1<<30');assert ast.dump(ast.parse(changed.replace('cap=1<<30',old)))==ast.dump(ast.parse(text));ns=dict(vars(m),HERE=here or H/'scopes'/key)
 for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
 exec(compile(changed,str(source)+':original_oneGiB_phase','exec'),ns);ns['phase'](task or a.NATIVE_TASK,kind)
