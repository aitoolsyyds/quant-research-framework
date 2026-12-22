from pathlib import Path
import json,hashlib,runpy,sys
HERE=Path(__file__).resolve().parent
snap=json.loads((HERE/'snapshot.json').read_text())
for name,digest in snap['source_code'].items():
 assert hashlib.sha256(Path(name).read_bytes()).hexdigest()==digest
source=next(n for n in snap['source_code'] if n.endswith('/tech265_capacity_checkpoint_wire_v2/resume_entry.py'))
sys.path.insert(0,str(Path(source).parent))
runpy.run_path(source,run_name='__main__')
