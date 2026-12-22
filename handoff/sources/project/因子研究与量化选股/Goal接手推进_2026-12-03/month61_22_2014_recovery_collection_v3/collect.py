"""Original recovery validator; adapter identity read from actual launch schema."""
from pathlib import Path
import sys,importlib.util,ast,json,hashlib
HERE=Path(__file__).resolve().parent;E=HERE.parent/'month61_22_2014_lifecycle_execution_v2';SOURCE=E/'collect.py'
sys.path.insert(0,str(E));s=importlib.util.spec_from_file_location('_original_completed_recovery_validator',SOURCE);c=importlib.util.module_from_spec(s);s.loader.exec_module(c)
raw=SOURCE.read_text();n=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='collect');code=ast.get_source_segment(raw,n)
old="bridge=doc(folder/'RUNTIME_LOGICAL_BRIDGE.json')";assert code.count(old)==1;code=code.replace(old,old+";adapter=doc(folder/'adapter_launched.json')")
old="[launch['pgid'],completed['adapter_start_identity']]";assert code.count(old)==1;code=code.replace(old,"[launch['pgid'],adapter['adapter_start_identity']]")
exec(compile(code,str(SOURCE)+':actual_adapter_launch_identity_schema','exec'),vars(c))
def collect():
 result=c.collect()
 if result['eligible']:
  for phase in ['compute','check']:
   folder=c.STATE/'attempts'/c.ID/(phase+'-002');launch=c.doc(folder/'worker_launched.json');adapter=c.doc(folder/'adapter_launched.json');completed=c.doc(folder/'worker_completed.json');exit=c.doc(folder/'exit.json')
   for key in ['adapter_pid','argv_sha256','claim_token','pgid','pid','start_identity']:
    assert adapter[key]==completed[key],('ADAPTER_COMPLETION_BINDING',key)
   assert adapter['pid']==launch['pid']and adapter['start_identity']==launch['start_identity']and adapter['adapter_start_identity']==exit['adapter_start_identity']
   result['evidence'].append(c.pin(folder/'adapter_launched.json'))
 return result
if __name__=='__main__':
 assert sys.argv[1:]==['plan'];r=collect();(HERE/'COLLECTION_PLAN.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in r.items()if k!='evidence'},ensure_ascii=False))
