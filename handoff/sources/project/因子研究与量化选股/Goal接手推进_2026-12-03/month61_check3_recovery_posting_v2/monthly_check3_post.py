"""Mixed compute001/check003 record plus original GC records, same shared atomic writer."""
from pathlib import Path
import importlib.util,json,sys,math
H=Path(__file__).resolve().parent;G=H.parent;REC=G/'month61_25_2019_check_recovery_v2';GC=G/'month61_gc_execution_v1';OLDPOST=G/'month61_gc_posting_v2';ID='month61.25.2019'
def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
sys.path.insert(0,str(REC));context=load(REC/'recovery_context_v2.py','_posting_recovery_context');collector=load(REC/'recovery_collect_v2.py','_posting_recovery_validator');original=load(OLDPOST/'post.py','_existing_gc_shared_poster');pin=context.pin;doc=context.doc;checked=context.checked;v=original.v

def verify_release():
 for r in doc(H/'RELEASE.json')['pins']+doc(H/'PLAN.json')['pins']:checked(r)

def adoption():
 verify_release();p=H/'ROOT_ADOPTION.json'
 if not p.exists():return None
 a=doc(p);assert a['status']=='ROOT_ADOPTED_MONTH61_CHECK003_AND_EXISTING_GC_POSTER_V1'and a['scope']==ID and a['poster_release']==pin(H/'RELEASE.json')and a['recovery_ready']==pin(REC/'READY.json')and a['recovery_proof']==pin(REC/'VERIFIED_RECOVERY.json')and a['existing_gc_adoption']==pin(OLDPOST/'ROOT_VALIDATOR_ADOPTION.json')
 return pin(p)

def posted_slots():return {s for line in v.shared.snapshot(v.shared.CTL)['raw'][v.L.EVENTS].splitlines()for s in json.loads(line).get('slots',[])}
def validate_comparison(value):
 required=dict(mode='tolerance',passed=True,abs=1e-12,rel=1e-10)
 assert set(value)==set(required)|{'max_abs_error'},'EXACT_ORIGINAL_COMPARISON_SCHEMA'
 assert all(type(value[k])is type(v)and value[k]==v for k,v in required.items()),'ORIGINAL_TOLERANCE_AND_PASSED_REQUIRED'
 error=value['max_abs_error'];assert type(error)in[float,int]and math.isfinite(error)and 0<=error<=value['abs'],'MAX_ABS_ERROR_NOT_PROVEN_WITHIN_ABSOLUTE_TOLERANCE'
 # Here max_error<=absolute tolerance already proves every observed absolute error passes;
 # do not invent a relative-error denominator or discard the original metric.
 return value

def recovery_record(root_adoption):
 if ID in posted_slots():return []
 proof=collector.collect();assert proof==doc(REC/'VERIFIED_RECOVERY.json')and proof['eligible']and proof['keys']==31171 and proof['samples']==1464 and proof['check_attempt']==3 and proof['retained_compute_attempt']==1
 f=context.STATE/'attempts'/ID;receipt=f/'check-003/receipt.json';r=doc(receipt);assert r['status']=='passed'and r['complete']is True and r['task_identity']==proof['logical_identity'];validate_comparison(r['comparison'])
 native={}
 for phase,index in [('compute',1),('check',3)]:
  p=f/f'{phase}-{index:03d}/exit.json';e=doc(p);assert e['native_exit']==e['supervisor_exit']==0 and e['reason']is None and e['attempt']==index and e['sqlite_written']is False;native[phase]=dict(exit=pin(p),pid=e['pid'],wall_seconds=e['wall_seconds'],attempt=index)
 record=dict(scope=ID,formal_keys=31171,independent_samples=1464,acceptance=pin(REC/'VERIFIED_RECOVERY.json'),inventory=pin(v.shared.INVENTORY),receipt=pin(receipt),native=native,full_key_sha256=r['scope']['full_key_sha256'],sample_key_sha256=r['scope']['sample_key_sha256'],gc_runtime_binding=dict(runtime_identity=proof['runtime_identity'],logical_identity=proof['logical_identity'],retained_keys=proof['retained_keys'],node=proof['node'],code_release=proof['code_release'],controller_adoption=root_adoption,legacy_scheduler_status_changed=False),check_recovery=dict(node=proof['check_recovery_node'],code_release=proof['check_recovery_code_release'],retained_compute_attempt=1,new_check_attempt=3,comparison=r['comparison'],old_failed_checks=doc(REC/'PLAN.json')['prior_failed_check_exits'],root_adoption=root_adoption),all_keys_independent_arithmetic=False,effects=False)
 return [record]

def records():
 a=adoption()
 if a is None:return []
 result=recovery_record(a)+original.records();assert len(result)==len({r['scope']for r in result});return result

def post_for_controller():
 assert adoption()is not None,'WAIT_REAL_ROOT_ADOPTION_NO_PUBLICATION'
 rows=records();return v.publish(v.shared.CTL,rows)

def owner():
 verify_release();binding=REC/'CONTINUATION_BINDING.json';b=doc(binding);assert b['private_run']==pin(REC/'run.py')and b['private_code_release']==pin(REC/'CODE_RELEASE.json')and b['future_scopes']==doc(REC/'PLAN.json')['future_scopes']and b['projection_only']is True
 matches=[]
 for p in(GC/'attempts').glob('*/STARTED.json'):
  if p.stat().st_mtime_ns<binding.stat().st_mtime_ns:continue
  d=doc(p)
  if d['pid']==b['pid']and d['release']==pin(GC/'RELEASE.json'):matches.append((p,d))
 assert len(matches)==1,'EXACT_CONTINUATION_OWNER_START';p,d=matches[0];return dict(pid=d['pid'],identity=d['identity'],started=pin(p),continuation_binding=pin(binding),attempt=str(p.parent))

def plan():
 verify_release();return dict(scope=ID,keys=31171,compute_attempt=1,check_attempt=3,waiting_root_adoption=not(H/'ROOT_ADOPTION.json').exists(),owner=owner(),existing_gc_poster_forwarding=True,official_write=False)
if __name__=='__main__':
 assert sys.argv[1:]in[['plan'],['post']]
 print(json.dumps(plan()if sys.argv[1]=='plan'else post_for_controller(),ensure_ascii=False))
