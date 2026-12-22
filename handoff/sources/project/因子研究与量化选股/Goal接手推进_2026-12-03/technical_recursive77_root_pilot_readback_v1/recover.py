"""Independent cold re-decode only; no factor calculation or source modification."""
from pathlib import Path
import sys,json,importlib.util,os,hashlib
H=Path(__file__).resolve().parent;G=H.parent;V=G/'technical_recursive77_recovery_queue_v3'
assert sys.argv[1:]==['check','recursive77.pilot.root.cold.readback']
sys.path.insert(0,str(V))
import api
p=api.preflight(V/'scopes/block_244');scope=V/'scopes/block_244'
def load(path,name):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
qa=load(G/'technical_27_2024_firstblock_qa_v1/qa.py','_root_cold_original_qa')
entry,compact,base,core,c,catalog,checker,proof=qa.metadata_dependencies()
sys.path.insert(0,str(G/'technical_daily_compact_assembly_candidate_v4'))
from bounded_reader import Reader
from wire_book import WireBook
r=api.doc(scope/'STORAGE_RESULT.json');window=c.Window(c.table_from_pin(p['window'],'window',16<<20));book=WireBook(c);reader=Reader(compact)
expected={(day,'SHARADAR:109467',s['source_id'],component)for day in p['days']for s in catalog['sources']if s['source_id']in p['sources']for component in s['components']}
target=api.doc(api.checked(p['targets']));apps={x['observation_session']:x for x in target['appointments']};seen=set();states={}
def visit(row):
 key=tuple(row[x]for x in c.KEY);assert key in expected and key not in seen;seen.add(key)
 core.validate_rows([row],catalog,{})
 assert row['origin']=='REAL'and row['native_security_id']==109467 and row['source_namespace_id']==1
 app=apps[key[0]];assert row['signal_available_at']==app['score_at']and row['qualification_asof_at']==app['qualification_asof_at']
 c.raw_payload(row);states[row['status']]=states.get(row['status'],0)+1
for group in r['groups']:
 cm=api.doc(api.checked(group['commit']))
 for ref in list(cm['tables'].values())+[cm['window']]:api.checked(ref)
 reader(c,cm,Path(group['commit']['path']).parent,book,window,absorb=True,visit=visit)
assert seen==expected and len(seen)==r['keys']==428 and len(r['groups'])==308 and states==r['states']
report=dict(status='ROOT_INDEPENDENT_ORIGINAL_READER_FULL428_CANONICAL_RAWBITS_SCHEMA_CLOCK_GRID_PASSED',pid=os.getpid(),keys=len(seen),groups=len(r['groups']),states=states,canonical_key_sha256=hashlib.sha256(json.dumps(sorted(seen),separators=(',',':')).encode()).hexdigest(),source_storage_result=api.pin(scope/'STORAGE_RESULT.json'),source_accepted_block=api.pin(scope/'ACCEPTED_BLOCK.json'),original_numeric_samples=r['original_numeric_samples'],new_factor_calls=0,all_keys_independent_arithmetic=False,full265_year_complete=False)
with(H/'RESULT.json').open('x')as f:json.dump(report,f,indent=2);f.write('\n')
print(json.dumps(report))
