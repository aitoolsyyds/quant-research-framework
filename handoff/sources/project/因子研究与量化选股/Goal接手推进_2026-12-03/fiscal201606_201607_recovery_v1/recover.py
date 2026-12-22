"""Explicit native compute/check wrapper only; original function code objects are cloned unchanged."""
from pathlib import Path
import sys,json,importlib.util
H=Path(__file__).resolve().parent;TASK='fiscal162.201606.201607'
s=importlib.util.spec_from_file_location('_fiscal606607_binding_v1',H/'binding.py');b=importlib.util.module_from_spec(s)
if s.name not in sys.modules:sys.modules[s.name]=b;s.loader.exec_module(b)
else:b=sys.modules[s.name]
assert Path(b.__file__).resolve()==H/'binding.py','PRIVATE_BINDING_PATH'
bound=b.bound;v=b.load_file(H/'verify.py','_fiscal606607_verify_v1')
def main():
 assert len(sys.argv)==3 and sys.argv[1]in ['compute','check']and sys.argv[2]==TASK
 preflight,phase_evidence=v.preflight,v.phase_evidence
 preflight();selection=json.loads((H/'ROOT_SELECTION.json').read_text());ns=bound();assert selection['status']=='ROOT_SELECTED_FISCAL_201606_201607_MIXED_RECOVERY'and selection['plan']==ns['pin'](H/'RECOVERY_PLAN.json')and selection['code_release']==ns['pin'](H/'CODE_RELEASE.json')
 if sys.argv[1]=='check':phase_evidence('compute')
 ns['compute'if sys.argv[1]=='compute'else'independent'](TASK)
if __name__=='__main__':main()
