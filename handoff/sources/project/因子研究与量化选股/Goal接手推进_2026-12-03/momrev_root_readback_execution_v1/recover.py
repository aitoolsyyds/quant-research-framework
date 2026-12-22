from pathlib import Path
import sys,runpy,json,hashlib
H=Path(__file__).resolve().parent
assert sys.argv[1:]==['check','momrev.root.readback.full489677']
for r in json.loads((H/'RELEASE.json').read_text())['pins']:
 b=Path(r['path']).read_bytes();assert len(b)==r['bytes']and hashlib.sha256(b).hexdigest()==r['sha256']
p=H.parent/'momrev_final_state_execution_v1/root_readback.py';runpy.run_path(str(p),run_name='__main__')
