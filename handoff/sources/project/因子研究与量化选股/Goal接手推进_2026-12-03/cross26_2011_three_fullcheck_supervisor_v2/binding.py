"""Original five-scope binding; fix only nested-scope supervisor address."""
from pathlib import Path
import ast, importlib.util, sys
H=Path(__file__).resolve().parent
OLD=H.parent/'cross26_mixed_remaining5_collection_v1'
def bind(scope):
 s=importlib.util.spec_from_file_location('_reviewed_remaining5_binding',OLD/'binding.py')
 m=importlib.util.module_from_spec(s);sys.modules[s.name]=m;s.loader.exec_module(m)
 r=m.bind(scope)
 source=(H.parent/'cross26_2012_mixed_full_collection_v1/run.py').read_text()
 node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef) and n.name=='main')
 text=ast.get_source_segment(source,node)
 substitutions=[('ROOT_SELECTED_CROSS2012_MIXED_FULL_SCOPE_CHECK','ROOT_SELECTED_CROSS_MIXED_FULL_SCOPE_CHECK'),("source=H.parent/'fiscal_partial_recovery/supervise.py'","source=a.G/'fiscal_partial_recovery/supervise.py'")]
 original=text
 for old,new in substitutions:
  assert text.count(old)==1
  text=text.replace(old,new)
 inverse=text
 for old,new in reversed(substitutions):inverse=inverse.replace(new,old)
 assert ast.dump(ast.parse(inverse))==ast.dump(ast.parse(original))
 exec(compile(text,str(H/'binding.py')+':only_status_and_supervisor_address','exec'),r['run'])
 r['formal']['CANDIDATE_RELEASE']=H/'RELEASE.json'
 return r
