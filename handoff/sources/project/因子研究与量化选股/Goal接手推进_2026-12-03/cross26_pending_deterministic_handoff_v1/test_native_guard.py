"""Explicit synthetic receipt seam tests; does not create adopted ROOT or production evidence."""
from pathlib import Path
from types import SimpleNamespace,FunctionType
import tempfile,json
import bridge as b
import formal

def reject(fn):
 try:fn()
 except AssertionError:return
 raise AssertionError('BAD_NATIVE_ACCEPTED')
def test(mode):
 key='2012_00';dest=b.H/'scopes'/key;task='cross26.00.2012.mixed_full_collection_v1';e=dict(source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None,pid=123456,identity=[123456,'fixture'],peak_sampled_rss=1024);l=dict(pid=123456,identity=e['identity'],rss_cap=1<<30,argv=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(dest/'recover.py'),'check',task]);ref=lambda p:dict(path=str(p));binding=dict(check_exit=ref(dest/'native'/task/'check.exit.json'),check_launch=ref(dest/'native'/task/'check.launch.json'))
 old=None if mode=='FRESH_ORIGINAL_FULL_COLLECTOR'else dict(collection=ref(Path('explicit_fixture_old/COMPOSITE_COLLECTION.json')),metadata_merge_pid=777,native_exit=1)
 made=dict(old_artifact=old);collection=dict(metadata_merge_pid=123456 if old is None else 777,composite=dict(metadata_merge_pid=123456 if old is None else 777),full_check=ref(dest/'collection/FULL_CHECK.json')if old is None else ref(Path('explicit_fixture_old/FULL_CHECK.json')))
 result=dict(admission=ref(dest/'CHECK_ADMISSION.json'),pid=123456,old_collector=old,mode=mode,collection=ref(dest/'collection/COMPOSITE_COLLECTION.json')if old is None else old['collection'],full_check=ref(dest/'collection/FULL_CHECK.json')if old is None else ref(dest/'FULL_CHECK.json'))
 a=SimpleNamespace(NATIVE_TASK=task,pin=ref,doc=lambda r:made if r==result['admission']else dict(explicit_synthetic_full_report=True))
 fn=FunctionType(formal.native.__code__,formal.native.__globals__|dict(b=SimpleNamespace(admission=lambda k:made)));assert fn(key,a,binding,result,collection,e,l)
 reject(lambda:fn(key,a,binding,result,collection,e|dict(native_exit=1),l));reject(lambda:fn(key,a,binding,result,collection,e,l|dict(argv=[])));reject(lambda:fn(key,a,binding,result,collection,e,l|dict(identity=[123456,'wrong'])));reject(lambda:fn(key,a,binding,result|dict(mode='wrong'),collection,e,l));reject(lambda:fn(key,a,binding,result,collection,e|dict(peak_sampled_rss=(1<<30)+1),l))
 if old is None:reject(lambda:fn(key,a,binding,result,collection|dict(metadata_merge_pid=777),e,l))
 else:
  old['native_exit']=0;reject(lambda:fn(key,a,binding,result,collection,e,l))
 return dict(mode=mode,positive=True,negative_count=6,synthetic_only=True)
if __name__=='__main__':
 r=[test('FRESH_ORIGINAL_FULL_COLLECTOR'),test('EXISTING_FULL_ARTIFACT_COLD_QA')];b.save(b.H/'NATIVE_GUARD_RESULTS.json',dict(status='EXPLICIT_FIXTURE_RECEIPT_SEAMS_PASSED_NOT_NATIVE_OR_FACTOR',results=r));print(json.dumps(r))
