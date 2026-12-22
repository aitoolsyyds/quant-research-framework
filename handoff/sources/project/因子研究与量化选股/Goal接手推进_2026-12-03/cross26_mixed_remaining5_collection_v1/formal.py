from pathlib import Path
import importlib.util,sys,json
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_remaining5_mixed_binding',H/'binding.py');b=importlib.util.module_from_spec(s);sys.modules[s.name]=b;s.loader.exec_module(b)
def for_scope(key):return b.bind(H/'scopes'/key)['formal']
if __name__=='__main__':
 assert len(sys.argv)==3 and sys.argv[1]=='plan';print(json.dumps(for_scope(sys.argv[2])['plan']()))
