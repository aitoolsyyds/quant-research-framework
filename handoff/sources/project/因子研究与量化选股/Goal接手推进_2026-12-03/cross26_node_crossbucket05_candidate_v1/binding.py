"""Exact private changes to accepted cold probe, never to formulas/cache code."""
from pathlib import Path
import ast,importlib.util,sys
HERE=Path(__file__).resolve().parent;BASELINE=HERE.parent/'cross26_node_miss_cache_candidate_v1'
sys.path.append(str(BASELINE));import cache

def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def execute(plan_metadata,compare):
 original=load(BASELINE/'probe.py','_adopted_original037_probe');text=(BASELINE/'probe.py').read_text();node=next(n for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)and n.name=='execute');text=ast.get_source_segment(text,node)
 edits={"assert mode in['baseline','coldhit']":"assert mode=='coldhit'", "doc(HERE/'native/cache037.baseline/baseline.exit.json')":"doc(BASELINE/'native/cache037.baseline/baseline.exit.json')", "doc(HERE/'native/cache037.baseline/baseline.launch.json')":"doc(BASELINE/'native/cache037.baseline/baseline.launch.json')", "doc(HERE/'baseline/RESULT.json')":"doc(BASELINE/'baseline/RESULT.json')", "HERE/'node_cache'":"BASELINE/'node_cache'", "axis%64==4":"axis%64==plan['bucket']", "assert payload==doc(HERE/'baseline/EXACT_STATE.json'),'FULL_STATE_ROW_TRACE_OR_VALUE_DIFFERENCE'":"COMPARE_CROSS_BUCKET(payload,doc(BASELINE/'baseline/EXACT_STATE.json'),plan,contract)"}
 counts={"HERE/'node_cache'":2,"axis%64==4":2}
 for old,new in edits.items():
  if text.count(old)!=counts.get(old,1):raise ValueError('EXACT_ADOPTED_PROBE_SITE:'+old)
  text=text.replace(old,new)
 ns=vars(original)|dict(HERE=HERE,BASELINE=BASELINE,metadata=plan_metadata,COMPARE_CROSS_BUCKET=compare)
 exec(compile(text,str(BASELINE/'probe.py')+':independent_bucket05_cold_only','exec'),ns)
 return ns['execute']
