"""Actual canonical check_entry import after the exact prefix; wrong preloaded module rejects before context."""
from pathlib import Path
from types import FunctionType,SimpleNamespace
import sys,json,ast,copy
import fix

def main(key):
 s=fix.source(key);a=s['a'];fn=fix.bound_compare();calls=[]
 fake_sys=SimpleNamespace(modules={'stream_trace':SimpleNamespace(__file__='/EXPLICIT_WRONG_FIXTURE/stream_trace.py')},path=[]);bad=FunctionType(fn.__code__,fn.__globals__|dict(sys=fake_sys))
 try:bad(None,None,None,None)
 except AssertionError as e:assert 'CANONICAL_STREAM_IMPORT_POLLUTION'in str(e)
 else:raise AssertionError('WRONG_STREAM_CONTEXT_ACCEPTED')
 actual_load=fix.B.load
 def loader(path,name):
  module=actual_load(path,name)
  if path==fix.STREAM/'check_entry.py':
   original=module.source_function
   def bound_source(raw):
    exact=original(raw);assert 'STREAM_TRACE'in exact;calls.append('original_compare_AST_and_decode_site_verified');return "def compare(*args):\n return {'explicit_import_fixture_only':True,'fullcheck':False}\n"
   return SimpleNamespace(source_function=bound_source)
  return module
 # Only E.context and final compare are stubs; real check_entry/stream_trace imports and original AST guard execute.
 api=SimpleNamespace(services=lambda:(None,None,SimpleNamespace(context=lambda p:calls.append('fixture_context'))),checked=a.checked)
 probe=FunctionType(fn.__code__,fn.__globals__|dict(load=loader));result=probe(api,s['made']['plan'],s['collection'],fix.H/'fixture_not_written');assert result==dict(explicit_import_fixture_only=True,fullcheck=False)and calls==['fixture_context','original_compare_AST_and_decode_site_verified'];assert Path(sys.modules['stream_trace'].__file__).resolve()==fix.STREAM/'stream_trace.py'
 ns=fix.for_scope(key);assert ns['collect']()is None
 record=dict(status='CANONICAL_REAL_IMPORT_AND_WRONG_CONTEXT_NEGATIVE_PASSED_NOT_FULLCHECK',key=key,old_import_exit=1,canonical_stream_module=str(Path(sys.modules['stream_trace'].__file__).resolve()),real_original_compare_AST_guard=True,explicit_final_compare_stub=True,original_production_calls=0,merge_calls=0,formal_write=False)
 with(fix.H/'TEST_RESULTS.json').open('x')as f:json.dump(record,f,indent=2);f.write('\n')
 print(json.dumps(record))
if __name__=='__main__':main(sys.argv[1])
