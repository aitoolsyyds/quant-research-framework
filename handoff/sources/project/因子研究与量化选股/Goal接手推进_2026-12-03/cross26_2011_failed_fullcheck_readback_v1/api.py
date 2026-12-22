"""Cold original compare of existing full artifacts; failed collector remains native1."""
from pathlib import Path
from types import SimpleNamespace
import importlib.util,sys,json,ast,os
H=Path(__file__).resolve().parent;G=H.parent;OLD=G/'cross26_2011_three_fullcheck_supervisor_v2';KEYS={'2011_01':250458,'2011_02':282828,'2011_03':228124}
def load(p,name):
 if name in sys.modules:assert Path(sys.modules[name].__file__)==p;return sys.modules[name]
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
M=load(OLD/'binding.py','_failed_fullcheck_frozen_binding')
def binding(key):
 assert key in KEYS;r=M.bind(OLD/'scopes'/key);return r,r['api']
def preflight(key):
 r,a=binding(key);scope=a.H
 for ref in a.doc(a.pin(H/'scopes'/key/'PLAN.json'))['source']:a.checked(ref)
 for ref in json.loads((H/'CODE_RELEASE.json').read_bytes())['pins']:a.checked(ref)
 for ref in a.doc(a.pin(OLD/'RELEASE.json'))['pins']:a.checked(ref)
 p,B,A,E,q=a.preflight();ready=a.build_plan();admission=a.doc(a.pin(scope/'COLLECT_ADMISSION.json'));assert ready['plan']==admission['plan'];plan=ready['plan']
 e=a.doc(a.pin(scope/'native'/a.NATIVE_TASK/'check.exit.json'));l=a.doc(a.pin(scope/'native'/a.NATIVE_TASK/'check.launch.json'))
 assert e['source']=='OWN_SUBPROCESS_WAIT'and type(e['native_exit'])is int and e['native_exit']==1 and e['reason']is None and e['pid']==l['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30
 assert l['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(scope/'recover.py'),'check',a.NATIVE_TASK]
 proc=a.load(a.PIPE/'scheduler_v2/processes.py','_failed_fullcheck_processes');assert proc.process_identity(e['pid'])is None
 log=scope/'native'/a.NATIVE_TASK/'check.log';assert "KeyError: 'independent_samples'"in log.read_text()
 collection=a.doc(a.pin(scope/'collection/COMPOSITE_COLLECTION.json'));full=a.doc(collection['full_check']);c=collection['composite']
 assert collection['metadata_merge_pid']==c['metadata_merge_pid']==e['pid']and collection['status']=='FULL_COMPOSITE_ORIGINAL_STRUCTURE_AND_FIXED_SAMPLES_PENDING_ROOT_ADOPTION'
 assert collection['full_check']==a.pin(scope/'collection/FULL_CHECK.json')and full['status']=='passed'and full['complete']is True and full['differences']==0 and full['independent_samples']==312 and full['full_keys']==c['keys']==plan['expected_keys']==KEYS[key]and full['states']==c['states']and full['scope']==plan['scope']==c['output_scope']
 assert c['request']==plan['request']and c['shared_manifest']==plan['shared_manifest']and c['sources']==26 and c['actual_native_provenance']==plan['validated_groups']
 for entry in plan['validated_groups']:a.admit(plan,entry)
 members=[]
 for pair in collection['source_member_mapping']:
  a.checked(pair['original']);a.checked(pair['merged']);assert pair['original']['bytes']==pair['merged']['bytes']and pair['original']['sha256']==pair['merged']['sha256'];members.append(pair['merged'])
 assert members==c['files']and sum(x['bytes']for x in members)<256<<20
 request=a.doc(plan['request']);assert E.full_scope_output_budget(request,members)==collection['annual_output_budget']
 return r,a,plan,collection,full,dict(launch=a.pin(scope/'native'/a.NATIVE_TASK/'check.launch.json'),exit=a.pin(scope/'native'/a.NATIVE_TASK/'check.exit.json'),log=a.pin(log),native_exit=1)
def check(key):
 r,a,plan,collection,oldfull,failed=preflight(key);dest=H/'scopes'/key;assert not(dest/'FULL_CHECK.json').exists()and not(dest/'RESULT.json').exists()
 _,_,E=a.services();E.context(plan);sys.path.insert(0,str(a.PIPE/'other39_cross26'));original=__import__('check');sys.path.insert(0,str(G/'cross26_check_stream_v3'));source=load(G/'cross26_check_stream_v3/check_entry.py','_failed_fullcheck_source');stream=load(G/'cross26_check_stream_v3/stream_trace.py','_failed_fullcheck_stream')
 out=a.H/'collection/pairs';virtual=dict(path=str(out/'RESULT_READY.json'),bytes=-1,sha256='VIRTUAL_COMPOSITE_METADATA_ONLY');ns=vars(original)|dict(pin=lambda p:virtual if p==out/'RESULT_READY.json'else original.pin(p),doc=lambda ref:collection['composite']if ref==virtual else original.doc(ref),STREAM_TRACE=lambda ref,cap:stream.stream_trace(ref,cap,original.read))
 exec(compile(source.source_function(a.checked(plan['checker']).read_text()),'<original_cross26_cold_artifact_compare>','exec'),ns);receipt=ns['compare'](plan['request'],plan['gold'],out,dest/'FULL_CHECK.json');assert a.doc(receipt)==oldfull
 result=dict(status='FAILED_COLLECTOR_ARTIFACTS_ORIGINAL_FULL_COMPARE_PASSED_PENDING_ROOT',pid=os.getpid(),scope_key=key,keys=KEYS[key],full_check=receipt,collection=a.pin(a.H/'collection/COMPOSITE_COLLECTION.json'),admission=a.pin(a.H/'COLLECT_ADMISSION.json'),failed_collector=failed,original_collector_native_exit=1,orphan_compute_exit=None,single_native_compute_success_claimed=False,factor_compute_calls=0,merge_calls=0,formal_posted=False)
 a.save(dest/'RESULT.json',result);return result
