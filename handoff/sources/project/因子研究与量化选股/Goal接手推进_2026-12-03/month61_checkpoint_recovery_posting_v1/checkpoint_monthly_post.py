"""Root-adopted checkpoint2 validator plus original normal GC records/writer."""
from pathlib import Path
import importlib.util,json,sys,math
H=Path(__file__).resolve().parent;G=H.parent;REC=G/'month61_25_2021_checkpoint_recovery_v1';GC=G/'month61_gc_execution_v1';PREVIOUS=G/'month61_check3_recovery_posting_v2';ID='month61.25.2021'
def load(p,name):
 s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
sys.path.insert(0,str(REC));context=load(REC/'checkpoint_context_v1.py','_checkpoint_poster_context');collector=load(REC/'checkpoint_collect_v1.py','_checkpoint_poster_validator');prior=load(PREVIOUS/'monthly_check3_post.py','_adopted_month_shared_bridge');original=prior.original;v=prior.v;pin=context.pin;doc=context.doc;checked=context.checked

def verify_release():
 for r in doc(H/'RELEASE.json')['pins']+doc(H/'PLAN.json')['pins']:checked(r)
def adoption():
 verify_release();f=H/'ROOT_VALIDATOR_ADOPTION.json'
 if not f.exists():return None
 a=doc(f);assert a['status']=='ROOT_ADOPTED_MONTH61_CHECKPOINT2_ORPHAN_VALIDATOR_AND_GC_POSTER_V1'and a['scope']==ID and a['poster_release']==pin(H/'RELEASE.json')and a['recovery_ready']==pin(REC/'READY.json')and a['recovery_code']==pin(REC/'CODE_RELEASE.json')and a['retained_orphan']==pin(REC/'CHECKPOINT_RETAINED.json')and a['original_gc_adoption']==pin(original.H/'ROOT_VALIDATOR_ADOPTION.json')and a['root_recovery_adoption']==pin(REC/'ROOT_RECOVERY_ADOPTION.json')
 return pin(f)
def posted():return {slot for line in v.shared.snapshot(v.shared.CTL)['raw'][v.L.EVENTS].splitlines()for slot in json.loads(line).get('slots',[])}

def checkpoint_record(root_adoption):
 if ID in posted():return []
 if not(REC/'native_runs'/ID/'TERMINAL.json').exists()or not(REC/'VERIFIED_RECOVERY.json').exists():return []
 proof=collector.collect();assert proof==doc(REC/'VERIFIED_RECOVERY.json')and proof['eligible']and proof['keys']==35075 and proof['retained_keys']==12993 and proof['prior_adapter_exit']==1 and proof['prior_supervisor_exit_observed']is False
 f=context.STATE/'attempts'/ID;r=doc(f/'check-002/receipt.json');assert r['status']=='passed'and r['complete']is True and r['task_identity']==proof['logical_identity']
 expected=dict(mode='tolerance',passed=True,abs=1e-12,rel=1e-10);assert all(r['comparison'].get(k)==value for k,value in expected.items())
 if 'max_abs_error'in r['comparison']:assert type(r['comparison']['max_abs_error'])in[float,int]and math.isfinite(r['comparison']['max_abs_error'])and r['comparison']['max_abs_error']>=0
 # The original frozen collector validates all prespecified comparisons with original abs/rel.
 # Max absolute error alone lacks the sample relative denominator; preserve the full metric.
 native={}
 for phase in ['compute','check']:
  ep=f/(phase+'-002/exit.json');e=doc(ep);assert e['native_exit']==e['supervisor_exit']==0 and e['reason']is None and e['attempt']==2 and e['mode']=='checkpoint';native[phase]=dict(exit=pin(ep),pid=e['pid'],wall_seconds=e['wall_seconds'],attempt=2)
 return [dict(scope=ID,formal_keys=35075,independent_samples=proof['samples'],acceptance=pin(REC/'VERIFIED_RECOVERY.json'),inventory=pin(v.shared.INVENTORY),receipt=pin(f/'check-002/receipt.json'),native=native,full_key_sha256=r['scope']['full_key_sha256'],sample_key_sha256=r['scope']['sample_key_sha256'],gc_runtime_binding=dict(runtime_identity=proof['runtime_identity'],logical_identity=proof['logical_identity'],retained_keys=12993,node=proof['node'],code_release=proof['code_release'],controller_adoption=root_adoption,legacy_scheduler_status_changed=False),checkpoint_recovery=dict(prior_orphan_binding=proof['prior_orphan_binding'],prior_adapter_exit=1,prior_supervisor_exit_observed=False,retained_keys=12993,new_keys=22082,attempt=2,comparison=r['comparison'],root_validator_adoption=root_adoption,root_recovery_adoption=pin(REC/'ROOT_RECOVERY_ADOPTION.json')),all_keys_independent_arithmetic=False,effects=False)]

def records():
 a=adoption()
 if a is None:return []
 result=checkpoint_record(a)+original.records();assert len(result)==len({r['scope']for r in result});return result

def post_for_controller():
 assert adoption()is not None,'WAIT_REAL_ROOT_VALIDATOR_ADOPTION';return v.publish(v.shared.CTL,records())

def owner():
 verify_release();l=doc(REC/'LAUNCH.json');d=doc(REC/'ROOT_DISPATCH.json');assert l['pid']==d['pid']==63416 and l['argv']==[str(REC/'run.py'),'recover_then_continue']and d['argv'][-2:]==l['argv']and d['release']==pin(REC/'RELEASE.json')and l['code_release']==pin(REC/'CODE_RELEASE.json')and l['old_orphan_binding']==pin(REC/'CHECKPOINT_RETAINED.json')
 out=dict(pid=l['pid'],identity=l['identity'],launch=pin(REC/'LAUNCH.json'),root_dispatch=pin(REC/'ROOT_DISPATCH.json'),stage='checkpoint',started=None,attempt=None)
 f=REC/'CONTINUATION_BINDING.json'
 if f.exists():
  b=doc(f);assert b['pid']==l['pid']and b['private_run']==pin(REC/'run.py')and b['private_code_release']==pin(REC/'CODE_RELEASE.json')and b['future_scopes']==doc(REC/'PLAN.json')['future_scopes'];matches=[]
  for p in(GC/'attempts').glob('*/STARTED.json'):
   if p.stat().st_mtime_ns<f.stat().st_mtime_ns:continue
   x=doc(p)
   if x['pid']==l['pid']and x['identity']==l['identity']and x['release']==pin(GC/'RELEASE.json'):matches.append(p)
  assert len(matches)<=1,'CONTINUATION_OWNER_AMBIGUOUS';out['continuation_binding']=pin(f)
  if matches:out.update(stage='remaining576',started=pin(matches[0]),attempt=str(matches[0].parent))
  else:out['stage']='continuation_waiting_actual_start'
 return out
if __name__=='__main__':
 assert sys.argv[1:]in[['plan'],['post']]
 print(json.dumps(dict(scope=ID,keys=35075,waiting_root_validator=adoption()is None,checkpoint_verified=(REC/'VERIFIED_RECOVERY.json').exists(),owner=owner(),official_write=False)if sys.argv[1]=='plan'else post_for_controller(),ensure_ascii=False))
