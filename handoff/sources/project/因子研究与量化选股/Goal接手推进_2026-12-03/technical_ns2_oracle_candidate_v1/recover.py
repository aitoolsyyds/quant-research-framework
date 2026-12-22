from pathlib import Path
import sys,json,hashlib
H=Path(__file__).resolve().parent

def main(own):
 assert sys.argv[1:]==['expected','scope'],'EXPECTED_ONLY_NO_FACTOR_ACTION'
 plan=json.loads((H/'PLAN.json').read_text());assert str(own)in{r['paths'][m]['own']for r in plan['records']for m in['ns1','ns2']}
 for ref in json.loads((H/'RELEASE.json').read_text())['pins']:
  raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256']
 import pyarrow as pa
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 from bind_expected import main as expected
 expected(own)
