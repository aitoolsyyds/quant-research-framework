"""Original cross shared transaction; exact fresh or old-artifact metadata provenance."""
from pathlib import Path
from types import FunctionType
import ast
import bridge as b
H=b.H

def native(key,a,binding,result,collection,e,l):
 dest=H/'scopes'/key;task=a.NATIVE_TASK;made=a.doc(result['admission']);assert made==b.admission(key)
 assert binding['check_exit']==a.pin(dest/'native'/task/'check.exit.json')and binding['check_launch']==a.pin(dest/'native'/task/'check.launch.json')
 assert e['source']=='OWN_SUBPROCESS_WAIT'and type(e['native_exit'])is int and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==result['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30
 assert l['argv']==['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(dest/'recover.py'),'check',task]
 assert a.doc(result['full_check'])==a.doc(collection['full_check'])and result['old_collector']==made['old_artifact']
 if made['old_artifact']is None:
  assert result['mode']=='FRESH_ORIGINAL_FULL_COLLECTOR'and collection['metadata_merge_pid']==collection['composite']['metadata_merge_pid']==e['pid']and result['collection']==a.pin(dest/'collection/COMPOSITE_COLLECTION.json')and result['full_check']==a.pin(dest/'collection/FULL_CHECK.json')
 else:
  old=made['old_artifact'];assert result['mode']=='EXISTING_FULL_ARTIFACT_COLD_QA'and result['collection']==old['collection']and collection['metadata_merge_pid']==old['metadata_merge_pid']and old['native_exit']!=0 and result['full_check']==a.pin(dest/'FULL_CHECK.json')
 return True

def for_scope(key):
 a=b.api(key);b.check_code(a);source=b.G/'cross26_2012_mixed_full_collection_v1/formal.py';m=a.load(source,'_pending_original_mixed_formal');spec=b.SPECS[key];dest=H/'scopes'/key
 def base():
  a.services();return a.load(b.G/'cross26_composite_adoption_candidate_v1/formal.py','_pending_original_transaction')
 ns=dict(vars(m),H=dest,a=a,EXPECTED_KEYS=spec['keys'],ROOT_SCOPE=dict(bucket=spec['bucket'],year=spec['year']),CANDIDATE_RELEASE=H/'RELEASE.json',BIND_NATIVE=lambda binding,result,collection,e,l:native(key,a,binding,result,collection,e,l),base=base)
 for name,value in vars(m).items():
  if isinstance(value,FunctionType)and value.__globals__ is vars(m):
   fn=FunctionType(value.__code__,ns,value.__name__,value.__defaults__,value.__closure__);fn.__kwdefaults__=value.__kwdefaults__;ns[name]=fn
 ns['base']=base
 raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='collect');original=ast.get_source_segment(raw,node);text=original;start=text.index(" e=a.doc(b['check_exit'])");end=text.index(" full=a.doc(collection['full_check'])",start);old=text[start:end]
 edits=[(old," e=a.doc(b['check_exit']);l=a.doc(b['check_launch']);assert BIND_NATIVE(b,result,collection,e,l)\n"),("root['scope']==dict(bucket=0,year='2012')","dict(bucket=root['scope']['bucket'],year=root['scope']['year'])==(ROOT_SCOPE)"),('279162','EXPECTED_KEYS'),("a.pin(H/'RELEASE.json')","a.pin(CANDIDATE_RELEASE)")]
 for x,y in edits:assert text.count(x)==(2 if x=='279162'else 1),(x,text.count(x));text=text.replace(x,y)
 inverse=text
 for x,y in reversed(edits):inverse=inverse.replace(y,x)
 assert ast.dump(ast.parse(inverse),include_attributes=False)==ast.dump(ast.parse(original),include_attributes=False)
 assert "full['scope']==p['scope']==root['scope']"in text;exec(compile(text,str(H/'formal.py')+':only_actual_dual_provenance_scope_keys_release','exec'),ns);return ns
