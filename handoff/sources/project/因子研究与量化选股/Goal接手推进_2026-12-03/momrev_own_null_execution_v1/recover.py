from pathlib import Path
import sys,json,hashlib,runpy
H=Path(__file__).resolve().parent;C=H.parent/'momrev_own_null_scope_v2';phase,task=sys.argv[1:];assert task=='momrev.own.null.bucket00.batch00'and phase in ['tests','prepare','expected','produce','check','readback']
for r in json.loads((H/'RELEASE.json').read_text())['pins']:
 p=Path(r['path']);assert p.stat().st_size==r['bytes']and hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256'],'EXECUTION_RELEASE_DRIFT'
sys.path.insert(0,str(C))
if phase=='tests':
 runpy.run_path(str(C/'tests.py'),run_name='__main__');runpy.run_path(str(C/'test_metadata.py'),run_name='__main__')
elif phase=='readback':runpy.run_path(str(H/'readback.py'),run_name='__main__')
else:
 source=C/'run.py';sys.argv=[str(source),phase,'0']+([]if phase=='prepare'else['--batch','0']);runpy.run_path(str(source),run_name='__main__')
