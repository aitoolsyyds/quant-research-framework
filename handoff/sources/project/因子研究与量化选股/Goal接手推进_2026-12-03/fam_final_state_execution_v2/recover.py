from pathlib import Path
import sys,json,runpy,hashlib
HERE=Path(__file__).resolve().parent
phase,task=sys.argv[1:];assert task=='fam.final.state.full489677' and phase in ['expected','produce','check']
for ref in json.loads((HERE/'RELEASE.json').read_text())['pins']:
 raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
source=HERE.parent/'fam_final_state_context_v2/context.py';sys.argv=[str(source),phase]
runpy.run_path(str(source),run_name='__main__')
