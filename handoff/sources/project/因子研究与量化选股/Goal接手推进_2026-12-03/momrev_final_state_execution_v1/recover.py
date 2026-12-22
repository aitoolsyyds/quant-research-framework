from pathlib import Path
import sys,json,runpy,hashlib
H=Path(__file__).resolve().parent;C=H.parent/'momrev_final_state_context_v1'
phase,task=sys.argv[1:];assert task=='momrev.final.state.full489677'and phase in['collect','expected','produce','check']
for r in json.loads((H/'RELEASE.json').read_text())['pins']:
 raw=Path(r['path']).read_bytes();assert len(raw)==r['bytes']and hashlib.sha256(raw).hexdigest()==r['sha256']
sys.path.insert(0,str(C));source=C/('collect.py'if phase=='collect'else'context.py');sys.argv=[str(source)]+([]if phase=='collect'else[phase]);runpy.run_path(str(source),run_name='__main__')
