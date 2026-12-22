"""Run only bound existing independent expectation/witness scripts; no production entry."""
from pathlib import Path
from hashlib import sha256
import sys,json
HERE=Path(__file__).resolve().parent
phase,task=sys.argv[1:];assert phase in ('expected','check') and task in ('bucket_00','bucket_35')
release=json.loads((HERE/'DEMO_RELEASE.json').read_bytes())
for ref in release['pins']:
 p=Path(ref['path']);raw=p.read_bytes();assert len(raw)==ref['bytes'] and sha256(raw).hexdigest()==ref['sha256'],'DEMO_SOURCE_OR_CONTROL_DRIFT'
root=HERE/task;source=root/('build_expected.py' if phase=='expected' else 'verify.py')
code=source.read_bytes();exec(compile(code,str(source),'exec'),{'__file__':str(source),'__name__':'__main__'})
