import json,sys,hashlib
from pathlib import Path
from collections import Counter
from unittest.mock import patch
sys.dont_write_bytecode=True
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent
import active_input
original=pq.read_table;reads=[]
def onlylocal(path,*a,**kw):
 path=Path(path).resolve()
 if not path.is_relative_to(P):raise AssertionError('activevieworiginalsourceaccess')
 reads.append(str(path));return original(path,*a,**kw)
n=0;counts=Counter()
with patch.object(pq,'read_table',onlylocal):
 for packet in active_input.iter_input_parts():
  f=packet['facts'];q=packet['quality'];assert len(f)==len(q);n+=len(f);counts.update(f['identity_resolution'].to_pylist())
assert n==50872 and counts=={'DIRECT_UNIQUE_NATIVE_TICKER':50820,'UNRESOLVED_NATIVE_TICKER':52}
r=json.loads((P/'recovery_v1/identity_repair_receipt.json').read_text())
for x in r['facts_before']:assert hashlib.sha256(Path(x['path']).read_bytes()).hexdigest()==x['sha256']
# Original frozen pre-execution code/config/metadata bytes preserved after local recovery.
for x in json.loads((P/'pre_execution_manifest.json').read_text())['files']:assert hashlib.sha256(Path(x['path']).read_bytes()).hexdigest()==x['sha256']
(P/'active_view_checks.json').write_text(json.dumps({'status':'PASS_ACTIVE_LOCAL_INPUT_VIEW','rows':n,'identity_counts':counts,'local_cache_read_calls':len(reads),'original_sourcebody_reads':0,'original_facts_bytes_unchanged':True,'original_preexecution_bytes_unchanged':True,'version':active_input.VERSION},ensure_ascii=False,indent=2)+'\n');print('ACTIVE_VIEW_PASS',n)
