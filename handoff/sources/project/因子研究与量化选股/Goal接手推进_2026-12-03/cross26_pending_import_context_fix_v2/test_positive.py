"""Full real artifact/native/formal path with an explicitly in-memory synthetic ROOT envelope; no post."""
from pathlib import Path
from types import SimpleNamespace,FunctionType
from copy import deepcopy
from hashlib import sha256
import json,sys
import fix

def cell(value):return(lambda:value).__closure__[0]
def main(key):
 s=fix.source(key);a=s['a'];ns=fix.for_scope(key);d=fix.H/'scopes'/key;result=a.doc(a.pin(d/'RESULT.json'));task=a.NATIVE_TASK;full=a.doc(result['full_check']);assert result['status']=='CANONICAL_IMPORT_CONTEXT_COLD_FULL_COMPARE0_PENDING_ROOT'
 root=dict(status='ROOT_CROSS26_MIXED_ORPHAN_AND_NATIVE_FULL_SCOPE_ADOPTED_NOT_USABLE_FACTOR',scope=full['scope'],keys=full['full_keys'],states=full['states'],prespecified_state_samples=312,candidate_release=a.pin(fix.H/'RELEASE.json'),orphan_compute_exit=None,single_native_compute_success_claimed=False,finite_arithmetic_sample_cases=0,accepted_usable_factor_definitions=0,all_keys_independent_arithmetic=False,efficacy_authorized=False,full_reference_pool_confirmed=False,result=a.pin(d/'RESULT.json'),check_exit=a.pin(d/'native'/task/'check.exit.json'),check_launch=a.pin(d/'native'/task/'check.launch.json'))
 virtual={}
 def ref(path,body):
  raw=json.dumps(body,sort_keys=True).encode();r=dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest());virtual[str(path)]=(r,body);return r
 rr=ref(d/'ROOT_FULL_SCOPE_ACCEPTANCE.json',root);binding=dict(root=rr,root_document=root,result=root['result'],check_exit=root['check_exit'],check_launch=root['check_launch']);ref(d/'ROOT_BINDING.json',binding)
 assert not(d/'ROOT_BINDING.json').exists()and not(d/'ROOT_FULL_SCOPE_ACCEPTANCE.json').exists()
 class FixturePath(type(Path())):
  def exists(self):return str(self)in virtual or super().exists()
 fake=SimpleNamespace(**vars(a));fake.pin=lambda p:virtual[str(p)][0]if str(p)in virtual else a.pin(p)
 def document(r):
  if r['path']in virtual:assert r==virtual[r['path']][0];return virtual[r['path']][1]
  if r==root['result']:return result
  return a.doc(r)
 fake.doc=document
 wrapper=ns['collect'];closed={n:c.cell_contents for n,c in zip(wrapper.__code__.co_freevars,wrapper.__closure__)};original=closed['original'];original_clone=FunctionType(original.__code__,original.__globals__|dict(H=FixturePath(d),a=fake),original.__name__,original.__defaults__,original.__closure__);closed['original']=original_clone
 proxy=FunctionType(wrapper.__code__,wrapper.__globals__|dict(source=lambda k:s|dict(a=fake)),wrapper.__name__,wrapper.__defaults__,tuple(cell(closed[n])for n in wrapper.__code__.co_freevars));record=proxy();assert record['keys']==full['full_keys']and record['states']==full['states']
 original_tx=ns['base']();before=original_tx.S.snapshot(original_tx.S.CTL);added,after=original_tx.changes(original_tx.S.CTL,deepcopy(before),[record]);assert added==[a.TASK]or added==[]
 def reject_change(obj,key,value):
  saved=obj[key];obj[key]=value
  try:
   try:proxy()
   except (AssertionError,KeyError):return
   raise AssertionError('BAD_FORMAL_SCHEMA_ACCEPTED')
  finally:obj[key]=saved
 reject_change(result,'status','EXPLICIT_WRONG_STATUS_FIXTURE');reject_change(result,'import_failure',{});reject_change(result,'mode','EXPLICIT_WRONG_MODE_FIXTURE');reject_change(root,'scope',dict(bucket=0,year='2012'));reject_change(root,'scope',root['scope']|dict(bucket=1))
 assert not(d/'ROOT_BINDING.json').exists()and not(d/'ROOT_FULL_SCOPE_ACCEPTANCE.json').exists()
 output=dict(status='REAL_ARTIFACT_AND_TRUE_NATIVE0_FORMAL_POSITIVE_PATH_WITH_SYNTHETIC_ROOT_ONLY',key=key,keys=record['keys'],samples=312,eligible=added,positive_collect=True,original_transaction_plan=True,bad_status_failure_provenance_mode_short_scope_wrong_identity_rejected=True,root_envelope_in_memory_fixture_only=True,root_adoption_files_created=False,formal_writes=False,old_import_failure_exit=1,new_fullcheck_exit=0,original_orphan_exit=None)
 with(fix.H/'FORMAL_POSITIVE_RESULT.json').open('x')as f:json.dump(output,f,indent=2);f.write('\n')
 print(json.dumps(output))
if __name__=='__main__':main(sys.argv[1])
