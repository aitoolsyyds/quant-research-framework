from pathlib import Path
import sys,runpy,json,hashlib
HERE=Path(__file__).resolve().parent;SOURCE=HERE.parent/'fam_calendar_lag_real_v1'
phase,task=sys.argv[1:];assert task=='fam.calendar.lag.bucket00.smoke100'
for ref in json.loads((HERE/'RELEASE.json').read_text())['pins']:
 raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256']
import pyarrow as pa
pa.set_cpu_count(2);pa.set_io_thread_count(2)
sys.path.insert(0,str(SOURCE));sys.argv=[str(SOURCE/'run.py'),phase,'--bucket','0','--max-targets','100','--run-id','bucket00_smoke100']
runpy.run_path(str(SOURCE/'run.py'),run_name='__main__')
