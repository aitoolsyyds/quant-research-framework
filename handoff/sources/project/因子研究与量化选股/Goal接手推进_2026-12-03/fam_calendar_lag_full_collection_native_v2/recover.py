from pathlib import Path
import sys,runpy,json,hashlib
HERE=Path(__file__).resolve().parent
assert sys.argv[1:]==['collect','fam.calendar.lag.full.collection']
for ref in json.loads((HERE/'RELEASE.json').read_text())['pins']:
 raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
sys.path.insert(0,str(HERE.parent.parent/'本地自动流水线_2026-12-03/scheduler_v2'))
source=HERE.parent/'fam_calendar_lag_full_collection_v1/collect.py';sys.argv=[str(source)]
runpy.run_path(str(source),run_name='__main__')
