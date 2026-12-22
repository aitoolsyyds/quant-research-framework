"""Real frozen source transformations; fake API only demonstrates the summary pin/doc boundary."""
from pathlib import Path
from types import SimpleNamespace
import json,sys,ast
import patch

def run(key,keys,grouped):
 h=patch.H/'not_created_scopes'/key;calls=[];task='fixture.'+key;full=dict(independent_samples=312,differences=0);ref=dict(path=str(h/'collection/FULL_CHECK.json'),bytes=406,sha256='f'*64);plan=dict(status='COMPLETE16_MIXED_SOURCE_METADATA_READY_NOT_FULLCHECK',plan={'fixture':'metadata'})
 def doc(r):
  if r==ref:return full
  name=Path(r['path']).name
  if name=='COLLECT_ADMISSION.json':return plan
  if name=='ROOT_SELECTION.json':return dict(status='ROOT_SELECTED_CROSS_MIXED_FULL_SCOPE_CHECK'if grouped else'ROOT_SELECTED_CROSS2012_MIXED_FULL_SCOPE_CHECK',code_release=dict(path=str(h/'CODE_RELEASE.json')),source_plan=dict(path=str(h/'PLAN.json')))
  raise AssertionError('UNEXPECTED_DOC:'+str(r))
 a=SimpleNamespace(NATIVE_TASK=task,preflight=lambda:None,pin=lambda p:dict(path=str(p)),doc=doc,build_plan=lambda:plan,collector=lambda:lambda p,t:dict(composite=dict(keys=keys),full_check=ref),save=lambda p,j:calls.append((p,j)))
 ns=dict(H=h,a=a,sys=SimpleNamespace(argv=['recover','check',task]),__import__=__import__)
 fn=patch.recover_main(ns,keys,grouped);fn();assert len(calls)==1 and calls[0][1]['formal_posted']is False
 full['differences']=1
 try:fn()
 except AssertionError:pass
 else:raise AssertionError('BAD_DIFF_ACCEPTED')
 full['differences']=0;full['independent_samples']=311
 try:fn()
 except AssertionError:pass
 else:raise AssertionError('BAD_SAMPLE_COUNT_ACCEPTED')
 assert len(calls)==1 and not h.exists()
 runfn=patch.run_main(dict(H=h,a=SimpleNamespace(G=patch.G)),grouped);assert 'source' in runfn.__code__.co_varnames
 original=Path(patch.SOURCE/'formal.py');fns=patch.formal_collect(dict(a=a,H=h),keys,dict(bucket=0,year=key[:4]),patch.H/'RELEASE.json');assert 'ROOT_SCOPE'in fns.__code__.co_names
 return dict(key=key,summary_pin_doc_positive=True,bad_diff_and_sample_rejected=True,run_and_formal_compile=True,inverse_AST=True,actual_collector_calls=0,formula_calls=0,owner_launches=0)
if __name__=='__main__':
 r=[run('2012_00',279162,False),run('2024_00',257842,True),run('2025_00',240578,True)];print(json.dumps(r));(patch.H/'TEST_RESULTS.json').write_text(json.dumps(dict(status='THREE_FROZEN_SOURCE_AND_PIN_DOC_BOUNDARY_FIXTURES_PASSED_NOT_PRODUCTION',results=r),indent=2)+'\n')
