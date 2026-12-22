"""Cheap wait/branch tests plus actual original1GiB native metadata/formal entry."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
from copy import deepcopy
import json,tempfile,sys,os
import bridge as b

def reject(fn):
 try:fn()
 except (AssertionError,ValueError):return
 raise AssertionError('NEGATIVE_ACCEPTED')
def unit():
 ready=dict(continuation_failed=False,continuation_live=False,continuation_terminal=True,missing_groups=[],old_wait_live=False,old_native_live=False,old_natives=[])
 assert b.decision(ready)=='READY'
 for f in ['old_wait_live','old_native_live','continuation_live']:assert b.decision(ready|{f:True})=='WAIT'
 assert b.decision(ready|dict(continuation_failed=True))=='SOURCE_FAILED'
 assert b.decision(ready|dict(continuation_terminal=False))=='SOURCE_GONE_UNCLOSED'
 assert b.decision(ready|dict(missing_groups=['000_008']))=='SOURCE_GONE_UNCLOSED'
 with tempfile.TemporaryDirectory(prefix='branch_',dir=b.H)as tmp:
  root=Path(tmp);key='2012_00';dest=root/'scopes'/key;dest.mkdir(parents=True)
  # Only new fixture files; no production results or adopted ROOT receipts are constructed.
  full=dict(status='passed',complete=True,full_keys=279162,independent_samples=312,differences=0);ref=dict(path=str(root/'fixture_FULL_CHECK.json'),bytes=1,sha256='fixture');calls=[]
  def make(old):
   made=dict(plan={'fixture':True},old_artifact=old)
   def doc(ref0):return made if Path(ref0['path']).name=='CHECK_ADMISSION.json'else full if ref0==ref else dict(full_check=ref,composite={'fixture':True})
   def collector():
    def run(plan,target):calls.append('collect');return dict(full_check=ref,composite=dict(keys=279162))
    return run
   a=SimpleNamespace(doc=doc,pin=lambda p:dict(path=str(p)),collector=collector)
   def compare(*args):calls.append('compare');return ref
   ns=b.check.__globals__|dict(H=root,preflight=lambda k:(a,{},{}),admission=lambda k:made,compare_existing=compare)
   return FunctionType(b.check.__code__,ns),a
  fn,a=make(None);r=fn(key);assert r['mode']=='FRESH_ORIGINAL_FULL_COLLECTOR'and calls==['collect']and r['factor_compute_calls']==0
  (dest/'RESULT.json').unlink();calls.clear();fn,a=make(dict(collection=dict(path='fixture_old_collection'),full_check=ref,native_exit=1));r=fn(key);assert r['mode']=='EXISTING_FULL_ARTIFACT_COLD_QA'and calls==['compare'];reject(lambda:fn(key))
  partial=root/'partial';(partial/'collection').mkdir(parents=True);fn=FunctionType(b.old_artifact.__code__,b.old_artifact.__globals__|dict(SPECS={key:dict(old=partial)}));reject(lambda:fn(key,None,{}));assert not(partial/'collection/COMPOSITE_COLLECTION.json').exists()
 return dict(wait_identity_states=True,both_check_routes=True,artifact_never_recollects=True,existing_result_rejected=True,partial_collection_preserved=True,fixture_formula_calls=0)

def entry(key):
 a,p,q=b.preflight(key);state=b.owners(key,p,q,a)
 import formal
 ns=formal.for_scope(key);assert ns['collect']()is None
 _,_,E=a.services()
 if key!='2012_00':
  B,A,E=a.services();assert E.context is B.context and E.collect_receipt is B.R.collect_receipt and B.segment.__globals__['module']is B.source_module
 return dict(status='TRUE_SOURCE_NATIVE_ENTRY_FIXTURE0_NOT_SCOPE_PASS',key=key,keys=q['keys'],samples=q['sample_count'],wait_state=state,formal_complete_scope_and_provenance_factory=True,original_ns2_roles_preserved=key!='2012_00',formula_calls=0,collector_calls=0,post_calls=0)
if __name__=='__main__':
 assert len(sys.argv)==2 and sys.argv[1]in ['unit',*b.SPECS]
 if sys.argv[1]=='unit':r=unit();b.save(b.H/'UNIT_RESULTS.json',r);print(json.dumps(r))
 else:
  key=sys.argv[1];dest=b.H/'fixture'/key;dest.mkdir(parents=True,exist_ok=True);task=key+'.entry_fixture';(dest/'recover.py').write_text("from pathlib import Path\nimport sys,json\nsys.path.insert(0,"+repr(str(b.H))+");import tests\nassert sys.argv[1:]==['fixture',"+repr(task)+"];print(json.dumps(tests.entry("+repr(key)+")))\n");b.phase(key,'fixture',dest,task);print(json.dumps(dict(key=key,native_fixture=0)))
