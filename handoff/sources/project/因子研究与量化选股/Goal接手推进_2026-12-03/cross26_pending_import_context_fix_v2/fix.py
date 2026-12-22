"""Canonical stream module context only; original cold compare and original failed artifacts stay frozen."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import ast,copy,importlib.util,sys,json,os
H=Path(__file__).resolve().parent;G=H.parent;OLD=G/'cross26_pending_deterministic_handoff_v1';STREAM=G/'cross26_check_stream_v3'
def load(p,name):
 if name in sys.modules:assert Path(sys.modules[name].__file__)==p;return sys.modules[name]
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
B=load(OLD/'bridge.py','_cross_pending_immutable_v1_bridge')
def doc(p):return json.loads(Path(p).read_bytes())
def pin(p):return B.api('2012_00').pin(Path(p))
def code():
 for ref in doc(H/'CODE_RELEASE.json')['pins']:assert pin(ref['path'])==ref,'V2_SOURCE_PIN_DRIFT'
 for ref in doc(OLD/'RELEASE.json')['pins']:assert pin(ref['path'])==ref,'OLD_FROZEN_RESULT_OR_SOURCE_DRIFT'
 if(H/'RELEASE.json').exists():
  for ref in doc(H/'RELEASE.json')['pins']:assert pin(ref['path'])==ref,'FROZEN_V2_RELEASE_DRIFT'

def bound_compare():
 source=(OLD/'bridge.py').read_text();original=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='compare_existing');node=copy.deepcopy(original)
 prefix=ast.parse("existing_stream=sys.modules.get('stream_trace')\nif existing_stream is not None:\n assert Path(existing_stream.__file__).resolve()==STREAM_IMPORT_HOME/'stream_trace.py','CANONICAL_STREAM_IMPORT_POLLUTION'\nsys.path.insert(0,str(STREAM_IMPORT_HOME))").body;node.body=prefix+node.body;restored=copy.deepcopy(node);restored.body=restored.body[len(prefix):];assert ast.dump(restored,include_attributes=False)==ast.dump(original,include_attributes=False)
 ns=vars(B)|dict(STREAM_IMPORT_HOME=STREAM);exec(compile(ast.fix_missing_locations(ast.Module(body=[node],type_ignores=[])),str(H/'fix.py')+':only_canonical_stream_import_context','exec'),ns);return ns['compare_existing']

def source(key):
 assert key in B.SPECS;code();a=B.api(key);a.preflight();old=OLD/'scopes'/key;task=a.NATIVE_TASK;folder=old/'native'/task;assert(folder/'check.exit.json').exists(),'WAIT_ORIGINAL_HANDOFF_NATIVE_TERMINAL';e=a.doc(a.pin(folder/'check.exit.json'));l=a.doc(a.pin(folder/'check.launch.json'));made=a.doc(a.pin(old/'CHECK_ADMISSION.json'));state=a.doc(a.pin(old/'STARTED.json'));failure=a.doc(a.pin(old/'FAILED.json'))
 assert e['source']=='OWN_SUBPROCESS_WAIT'and type(e['native_exit'])is int and e['native_exit']==1 and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30
 assert l['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(old/'recover.py'),'check',task]
 log=folder/'check.log';assert "ModuleNotFoundError: No module named 'stream_trace'"in log.read_text()and 'compare_existing'in log.read_text()and failure['status']=='HANDOFF_FAILED_OR_INTERRUPTED_PRESERVE_NO_AUTO_RETRY'
 for pid,identity in [(e['pid'],e['identity']),(state['pid'],state['identity'])]:
  actual=B.process().process_identity(pid);assert actual is None or list(actual)!=identity,'WAIT_EXACT_OLD_HANDOFF_OR_QA_STILL_LIVE'
 assert made['status']=='ADMITTED_EXISTING_COMPLETE_ARTIFACT_COLDQA'and made['old_artifact']is not None and not(old/'RESULT.json').exists()and not(old/'FULL_CHECK.json').exists(),'NO_REPEAT_OF_SUCCESSFUL_COLD_QA'
 ready=a.build_plan();assert ready['status']=='COMPLETE16_MIXED_SOURCE_METADATA_READY_NOT_FULLCHECK'and ready['plan']==made['plan'];artifact=B.old_artifact(key,a,made['plan']);assert artifact==made['old_artifact'];collection=a.doc(artifact['collection']);full=a.doc(artifact['full_check']);assert full['complete']is True and full['differences']==0 and full['independent_samples']==312
 failure_refs=dict(native_exit=1,launch=a.pin(folder/'check.launch.json'),exit=a.pin(folder/'check.exit.json'),log=a.pin(log),driver_started=a.pin(old/'STARTED.json'),driver_failure=a.pin(old/'FAILED.json'),source_release=a.pin(OLD/'RELEASE.json'))
 frozen=doc(H/'scopes'/key/'PLAN.json')
 for ref in frozen['pins']:a.checked(ref)
 assert frozen['import_failure']==failure_refs
 return dict(a=a,made=made,artifact=artifact,collection=collection,full=full,import_failure=failure_refs)

def check(key):
 s=source(key);a=s['a'];dest=H/'scopes'/key;assert not(dest/'FULL_CHECK.json').exists()and not(dest/'RESULT.json').exists();fn=bound_compare();report=fn(a,s['made']['plan'],s['collection'],dest);assert a.doc(report)==s['full'];B.save(dest/'CHECK_ADMISSION.json',s['made']);result=dict(status='CANONICAL_IMPORT_CONTEXT_COLD_FULL_COMPARE0_PENDING_ROOT',mode='EXISTING_FULL_ARTIFACT_COLD_QA',pid=os.getpid(),collection=s['artifact']['collection'],admission=a.pin(dest/'CHECK_ADMISSION.json'),full_check=report,old_collector=s['artifact'],import_failure=s['import_failure'],orphan_compute_exit=None,single_native_compute_success_claimed=False,factor_compute_calls=0,merge_calls=0,formal_posted=False);B.save(dest/'RESULT.json',result);return result

def for_scope(key):
 existing=sys.modules.get('bridge')
 if existing is not None:assert Path(existing.__file__).resolve()==OLD/'bridge.py','CANONICAL_ORIGINAL_FORMAL_BRIDGE_IMPORT_POLLUTION'
 sys.path.insert(0,str(OLD))
 old=load(OLD/'formal.py','_cross_pending_immutable_v1_formal')
 facade=SimpleNamespace(**(vars(B)|dict(admission=lambda k:source(k)['made'],check_code=lambda a:code())))
 native=FunctionType(old.native.__code__,old.native.__globals__|dict(H=H,b=facade),old.native.__name__,old.native.__defaults__,old.native.__closure__);factory=FunctionType(old.for_scope.__code__,old.for_scope.__globals__|dict(H=H,b=facade,native=native),old.for_scope.__name__,old.for_scope.__defaults__,old.for_scope.__closure__);ns=factory(key);original=ns['collect']
 def collect():
  result=original()
  if result is not None:
   s=source(key);a=s['a'];binding=a.doc(a.pin(H/'scopes'/key/'ROOT_BINDING.json'));actual=a.doc(binding['result']);assert actual['import_failure']==s['import_failure']and actual['status']=='CANONICAL_IMPORT_CONTEXT_COLD_FULL_COMPARE0_PENDING_ROOT'and actual['factor_compute_calls']==actual['merge_calls']==0 and actual['formal_posted']is False
  return result
 ns['collect']=collect;return ns
