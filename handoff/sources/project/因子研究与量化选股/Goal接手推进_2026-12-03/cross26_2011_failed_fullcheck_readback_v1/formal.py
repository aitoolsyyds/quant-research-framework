"""Original cross transaction and all original formal checks; split failed merge/new check identity admission."""
from pathlib import Path
import ast
import api
H=Path(__file__).resolve().parent

def new_native(a,key,b,result,collection,e,l):
 dest=H/'scopes'/key;task=a.TASK+'.failed_fullcheck_readback_v1';_,_,_,actual,_,failed=api.preflight(key);assert actual==collection and result['failed_collector']==failed and result['original_collector_native_exit']==1
 assert b['check_exit']==a.pin(dest/'native'/task/'check.exit.json')and b['check_launch']==a.pin(dest/'native'/task/'check.launch.json')
 assert e['source']=='OWN_SUBPROCESS_WAIT'and type(e['native_exit'])is int and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==result['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30
 assert l['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(dest/'recover.py'),'check',task]
 assert a.doc(result['full_check'])==a.doc(collection['full_check'])and result['full_check']==a.pin(dest/'FULL_CHECK.json')
 return True

def for_scope(key):
 r,a=api.binding(key);m=None
 # Reuse the real original module loaded by the frozen metadata binder.
 m=__import__('sys').modules['_remaining5_original2012_formal'];helper=__import__('sys').modules['_reviewed_remaining5_binding']
 ns=helper.clone_namespace(m,dict(H=H/'scopes'/key,a=a,EXPECTED_KEYS=api.KEYS[key],ROOT_SCOPE=dict(bucket=int(key[-2:]),year='2011'),CANDIDATE_RELEASE=H/'RELEASE.json',BIND_NEW_CHECK=lambda b,result,collection,e,l:new_native(a,key,b,result,collection,e,l)))
 source=Path(m.__file__).read_text();node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef)and n.name=='collect');text=ast.get_source_segment(source,node);start=text.index(" e=a.doc(b['check_exit'])");end=text.index(" full=a.doc(collection['full_check'])",start);old=text[start:end]
 edits=[(old," e=a.doc(b['check_exit']);l=a.doc(b['check_launch']);assert BIND_NEW_CHECK(b,result,collection,e,l)\n"),("dict(bucket=0,year='2012')",'(ROOT_SCOPE)'),('279162','EXPECTED_KEYS'),("a.pin(H/'RELEASE.json')","a.pin(CANDIDATE_RELEASE)")]
 for x,y in edits:assert x in text;text=text.replace(x,y)
 inverse=text
 for x,y in reversed(edits):inverse=inverse.replace(y,x)
 assert ast.dump(ast.parse(inverse))==ast.dump(ast.parse(ast.get_source_segment(source,node)))
 exec(compile(text,str(H/'formal.py')+':failed_merge_and_true_new_check_only','exec'),ns)
 # Frozen original base path is parent-relative; use its already reviewed Goal-root correction.
 ns['base']=r['formal']['base']
 return ns
