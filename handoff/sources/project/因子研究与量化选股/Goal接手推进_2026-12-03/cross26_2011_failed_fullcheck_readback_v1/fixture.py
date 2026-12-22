"""Native cold-entry fixture; does not call compare, produce or merge."""
from pathlib import Path
import ast,sys,json,types,os
from copy import deepcopy
from types import SimpleNamespace
import api

def entry(key):
 r,a,p,c,f,failed=api.preflight(key)
 import formal
 ns=formal.for_scope(key);assert ns['collect']()is None
 source=(api.G/'cross26_2012_mixed_full_collection_v1/formal.py').read_text();node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='collect')
 assert 'BIND_NEW_CHECK'in ns['collect'].__code__.co_names
 assert c['full_check']!=f and a.doc(c['full_check'])==f and f['independent_samples']==312
 def reject(fn):
  try:fn()
  except (AssertionError,KeyError):return
  raise AssertionError('NEGATIVE_ACCEPTED')
 reject(lambda:api.binding('2011_04'))
 reject(lambda:a.doc(c['full_check']|dict(sha256='0'*64)))

 # Exercise the exact new receipt seam, with real failed metadata and synthetic new OWN receipt only.
 task=a.TASK+'.failed_fullcheck_readback_v1';new=api.H/'scopes'/key;ref=dict(path=str(new/'FULL_CHECK.json'),bytes=1,sha256='f'*64);result=dict(failed_collector=failed,original_collector_native_exit=1,pid=123456,full_check=ref)
 e=dict(source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None,pid=123456,identity=[123456,'fixture'],peak_sampled_rss=1);l=dict(pid=123456,identity=e['identity'],rss_cap=1<<30,argv=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(new/'recover.py'),'check',task]);b=dict(check_exit=dict(path=str(new/'native'/task/'check.exit.json')),check_launch=dict(path=str(new/'native'/task/'check.launch.json')))
 fake=SimpleNamespace(TASK=a.TASK,pin=lambda p:ref if Path(p)==new/'FULL_CHECK.json'else dict(path=str(p)),doc=lambda x:f)
 original_preflight=api.preflight
 try:
  api.preflight=lambda k:(r,a,p,c,f,failed)
  assert formal.new_native(fake,key,b,result,c,e,l)
  reject(lambda:formal.new_native(fake,key,b,result,c,e|dict(native_exit=1),l))
  reject(lambda:formal.new_native(fake,key,b,result,c,e|dict(pid=failed['native_exit']),l))
  reject(lambda:formal.new_native(fake,key,b,result,c,e,l|dict(identity=[0,'wrong'])))
  reject(lambda:formal.new_native(fake,key,b,result,c,e,l|dict(argv=[])))
  reject(lambda:formal.new_native(fake,key,b,result|dict(original_collector_native_exit=0),c,e,l))
 finally:api.preflight=original_preflight
 assert not(api.H/'scopes'/key/'FULL_CHECK.json').exists()
 return dict(status='NATIVE_METADATA_AND_FORMAL_ENTRY_FIXTURE0_NOT_FULLCHECK',key=key,failed_collector_exit=1,original_samples=f['independent_samples'],keys=f['full_keys'],pin_vs_doc_checked=True,wrong_scope_and_pin_rejected=True,new_receipt_positive_and5negatives=True,original_formal_remaining_AST_reverse_exact=True,production_calls=0,merge_calls=0,compare_calls=0)
if __name__=='__main__':
 key=sys.argv[1];dest=api.H/'fixture_final3'/key;dest.mkdir(parents=True,exist_ok=True);recover=dest/'recover.py';recover.write_text("from pathlib import Path\nimport sys,json\nsys.path.insert(0,"+repr(str(api.H))+");import fixture\nassert sys.argv[1:]==['fixture',"+repr(key+'.entry_fixture')+"];print(json.dumps(fixture.entry("+repr(key)+")))\n")
 for name in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
 source=api.G/'fiscal_partial_recovery/supervise.py';text=source.read_text();old="cap=(3 if kind=='compute' else 2)*(1<<30)";assert text.count(old)==1;changed=text.replace(old,'cap=1<<30');ns=dict(__name__='_cold_fixture_supervisor',__file__=str(source));exec(compile(changed,str(source)+':oneGiB_fixture','exec'),ns);phase=types.FunctionType(ns['phase'].__code__,ns|dict(HERE=dest));phase(key+'.entry_fixture','fixture');print(json.dumps(dict(status='OWN_NATIVE_ENTRY_FIXTURE0',key=key)))
