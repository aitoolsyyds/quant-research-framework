from pathlib import Path
import importlib.util,sys,json
H=Path(__file__).resolve().parent
s=importlib.util.spec_from_file_location('_remaining5_mixed_binding',H/'binding.py');b=importlib.util.module_from_spec(s);sys.modules[s.name]=b;s.loader.exec_module(b)
assert len(sys.argv)==3 and sys.argv[1]in ['preflight','check','wait-check'];scope=H/'scopes'/sys.argv[2];assert scope.is_dir()
r=b.bind(scope);mode=sys.argv[1];sys.argv=[str(scope/'run.py'),mode]
if mode=='preflight':
 r['api'].preflight();state=r['api'].build_plan();print(json.dumps(dict(scope=r['cfg']['task'],keys=r['cfg']['keys'],samples=312,status=state['status'],missing=state.get('missing',[]),full_check_started=False)))
else:r['run']['main']()
