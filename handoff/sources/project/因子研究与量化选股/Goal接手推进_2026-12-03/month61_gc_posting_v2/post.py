"""Generic GC compatibility records, original monthly atomic publication."""
from pathlib import Path
import sys,importlib.util,json,hashlib
H=Path(__file__).resolve().parent;G=H.parent;E=G/'month61_gc_execution_v1';sys.path.insert(0,str(E))
s=importlib.util.spec_from_file_location('_root_generic_month_gc_collection',E/'collect.py');collector=importlib.util.module_from_spec(s);s.loader.exec_module(collector)
from gc_common import pin,doc,checked,need,STATE,job,verify_code
SOURCE=G.parent/'本地自动流水线_2026-12-03/validation/month61_annual_posting_v2/post.py';need(hashlib.sha256(SOURCE.read_bytes()).hexdigest()=='cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f','ORIGINAL_MONTHLY_WRITER')
s=importlib.util.spec_from_file_location('_root_generic_month_gc_transaction',SOURCE);v=importlib.util.module_from_spec(s);s.loader.exec_module(v)
def records():
 for r in doc(H/'RELEASE.json')['pins']:checked(r)
 policy=H/'ROOT_VALIDATOR_ADOPTION.json'
 if not policy.exists():return []
 adopted=doc(policy);need(adopted['status']=='ROOT_ADOPTED_GENERIC_GC_COMPATIBILITY_VALIDATOR'and adopted['code_release']==pin(E/'CODE_RELEASE.json')and adopted['release']==pin(E/'RELEASE.json'),'EXACT_CONTROLLER_VALIDATOR_ADOPTION');checked(adopted['first_root_acceptance'])
 manifest=verify_code();posted={s for line in v.shared.snapshot(v.shared.CTL)['raw'][v.L.EVENTS].splitlines()for s in json.loads(line).get('slots',[])};out=[]
 for item in manifest['jobs']:
  scope=item['scope'];p=E/'verified'/(scope+'.json')
  terminal=E/'native_runs'/scope/'TERMINAL.json'
  if scope in posted or not terminal.exists():continue
  need(not(E/'native_runs'/scope/'TERMINAL_FAILED.json').exists(),'FAILED_SCOPE_REQUIRES_REVIEW:'+scope)
  proof=collector.collect_scope(scope);need(proof['eligible']and proof['keys']==item['keys'],'EXACT_ACTUAL_SCOPE_PROOF')
  if p.exists():need(proof==doc(p),'ORIGINAL_VERIFIED_PROOF_DRIFT')
  acceptance=H/'accepted'/(scope+'.json');acceptance.parent.mkdir(exist_ok=True)
  if acceptance.exists():need(doc(acceptance)==proof,'CONTROLLER_ACCEPTANCE_DRIFT')
  else:
   with acceptance.open('x')as f:json.dump(proof,f,ensure_ascii=False,indent=2)
  node,old=job(scope);a=node['attempt'];rp=STATE/'attempts'/scope/f'check-{a:03d}/receipt.json';r=doc(rp);native={}
  for phase in ['compute','check']:
   ep=STATE/'attempts'/scope/f'{phase}-{a:03d}/exit.json';e=doc(ep);native[phase]=dict(exit=pin(ep),pid=e['pid'],wall_seconds=e['wall_seconds'])
  out.append(dict(scope=scope,formal_keys=proof['keys'],independent_samples=proof['samples'],acceptance=pin(acceptance),inventory=pin(v.shared.INVENTORY),receipt=pin(rp),native=native,full_key_sha256=r['scope']['full_key_sha256'],sample_key_sha256=r['scope']['sample_key_sha256'],gc_runtime_binding=dict(runtime_identity=proof['runtime_identity'],logical_identity=proof['logical_identity'],retained_keys=proof['retained_keys'],node=proof['node'],code_release=proof['code_release'],controller_adoption=pin(policy),legacy_scheduler_status_changed=False),all_keys_independent_arithmetic=False,effects=False))
 return out
def post_for_controller():return v.publish(v.shared.CTL,records())
if __name__=='__main__':
 need(sys.argv[1:]==['plan'],'READONLY_PLAN_CLI');r=records();print(json.dumps(dict(eligible=[x['scope']for x in r],keys=sum(x['formal_keys']for x in r),waiting_controller_adoption=not(H/'ROOT_VALIDATOR_ADOPTION.json').exists(),official_write=False)))
