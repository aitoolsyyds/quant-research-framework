from pathlib import Path
import sys,runpy,json,hashlib
HERE=Path(__file__).resolve().parent;SOURCE=HERE.parent/'fam_calendar_lag_real_v2'
phase,task=sys.argv[1:];assert task=='fam.calendar.lag.bucket00.smoke100.recheck'
for ref in json.loads((HERE/'RELEASE.json').read_text())['pins']:
 raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
sys.path.insert(0,str(SOURCE));sys.argv=[str(SOURCE/'recheck.py'),phase,'--old-run',str(HERE.parent/'fam_calendar_lag_real_v1/runs/bucket00_smoke100'),'--run-id','bucket00_smoke100_reuse_v1']
runpy.run_path(str(SOURCE/'recheck.py'),run_name='__main__')
