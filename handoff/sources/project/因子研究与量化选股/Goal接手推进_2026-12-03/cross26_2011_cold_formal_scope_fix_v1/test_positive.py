"""In-memory, explicitly synthetic ROOT envelope; all production/native evidence is real and read-only."""
from pathlib import Path
from types import SimpleNamespace,FunctionType
from copy import deepcopy
from hashlib import sha256
import sys,json,os
import formal

def test(key):
 ns=formal.for_scope(key);a=ns['a'];d=ns['H'];task=a.TASK+'.failed_fullcheck_readback_v1';result=a.doc(a.pin(d/'RESULT.json'));collection=a.doc(result['collection']);full=a.doc(result['full_check']);e=a.doc(a.pin(d/'native'/task/'check.exit.json'));l=a.doc(a.pin(d/'native'/task/'check.launch.json'))
 assert e['native_exit']==0 and e['pid']==l['pid']==result['pid'];root=dict(status='ROOT_CROSS26_MIXED_ORPHAN_AND_NATIVE_FULL_SCOPE_ADOPTED_NOT_USABLE_FACTOR',scope=full['scope'],keys=full['full_keys'],prespecified_state_samples=312,states=full['states'],candidate_release=a.pin(formal.original.H/'RELEASE.json'),orphan_compute_exit=None,single_native_compute_success_claimed=False,finite_arithmetic_sample_cases=0,accepted_usable_factor_definitions=0,all_keys_independent_arithmetic=False,efficacy_authorized=False,full_reference_pool_confirmed=False,result=a.pin(d/'RESULT.json'),check_exit=a.pin(d/'native'/task/'check.exit.json'),check_launch=a.pin(d/'native'/task/'check.launch.json'))
 virtual={}
 def vref(p,body):
  b=json.dumps(body,sort_keys=True).encode();ref=dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest());virtual[str(p)]=(ref,body);return ref
 rootref=vref(d/'ROOT_FULL_SCOPE_ACCEPTANCE.json',root);binding=dict(root=rootref,root_document=root,result=root['result'],check_exit=root['check_exit'],check_launch=root['check_launch']);vref(d/'ROOT_BINDING.json',binding)
 assert not(d/'ROOT_BINDING.json').exists()and not(d/'ROOT_FULL_SCOPE_ACCEPTANCE.json').exists(),'FIXTURE_CANNOT_REPLACE_REAL_ROOT'
 class FixturePath(type(Path())):
  def exists(self):return str(self)in virtual or super().exists()
 fake=SimpleNamespace(**vars(a));fake.pin=lambda p:virtual[str(p)][0]if str(p)in virtual else a.pin(p)
 def doc(ref):
  if ref['path']in virtual:assert ref==virtual[ref['path']][0];return virtual[ref['path']][1]
  return a.doc(ref)
 fake.doc=doc;gns=ns|dict(a=fake,H=FixturePath(d));collect=FunctionType(ns['collect'].__code__,gns,ns['collect'].__name__,ns['collect'].__defaults__,ns['collect'].__closure__);gns['collect']=collect
 record=collect();assert record['keys']==full['full_keys']and record['states']==full['states']
 original=ns['base']();before=original.S.snapshot(original.S.CTL);added,after=original.changes(original.S.CTL,deepcopy(before),[record]);assert added==[a.TASK]or added==[]
 def reject_scope(value):
  saved=root['scope'];root['scope']=value
  try:
   try:collect()
   except (AssertionError,KeyError):return True
   raise AssertionError('BAD_SCOPE_ACCEPTED')
  finally:root['scope']=saved
 reject_scope(dict(bucket=99,year='2011'));reject_scope(dict(bucket=full['scope']['bucket'],year='2011'));reject_scope(full['scope']|dict(candidates=1))
 assert not(d/'ROOT_BINDING.json').exists()and not(d/'ROOT_FULL_SCOPE_ACCEPTANCE.json').exists()
 return dict(key=key,keys=record['keys'],samples=312,actual_new_check_exit=e['native_exit'],old_collector_exit=1,orphan_compute_exit=None,positive_collect=True,actual_original_changes_plan=True,eligible=added,wrong_identity_short_scope_full_field_drift_rejected=True,synthetic_root_envelope_only=True,root_adoption_written=False,formal_write=False,proof=ns['scope_identity_patch_proof'])
if __name__=='__main__':print(json.dumps(test(sys.argv[1])))
