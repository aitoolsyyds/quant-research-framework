from pathlib import Path
import importlib.util,json,sys
H=Path(__file__).resolve().parent
assert sys.argv[1:]==['post','cross26.00.2011']
source=H.parent/'cross26_composite_adoption_candidate_v1/formal.py'
s=importlib.util.spec_from_file_location('_root_original_cross_formal',source);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
r=m.post_for_controller()
with(H/'POST_RESULT.json').open('x')as f:json.dump(r,f,ensure_ascii=False,indent=2)
print(json.dumps(r,ensure_ascii=False))
