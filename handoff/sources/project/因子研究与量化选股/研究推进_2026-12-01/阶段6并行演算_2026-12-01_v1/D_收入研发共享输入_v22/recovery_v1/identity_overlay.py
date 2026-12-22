"""Correct only derived int-vs-namespaced-ID comparison; input bytes immutable."""
import json,sys,hashlib
from pathlib import Path
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.parquet as pq
P=Path(__file__).resolve().parent;ROOT=P.parent;sys.path.insert(0,str(ROOT))
from signed_input_gate import require
require(json.loads((ROOT/'input_contract.json').read_text()))
def canonical_native_id(v):
 if isinstance(v,bool):raise ValueError('booleannotsecurityID')
 if isinstance(v,int)and v>0:return 'SHARADAR:'+str(v)
 if isinstance(v,str)and v.startswith('SHARADAR:')and v[9:].isdigit()and v[9:]==str(int(v[9:]))and int(v[9:])>0:return v
 if v is None:return None
 raise ValueError('nativeIDrequires positiveexactintegerorcanonicalnamespace')
def normalize_identity_row(r):
 sid=canonical_native_id(r['native_security_id'])
 if r['identity_resolution']=='TYPED_NATIVE_ID_MISMATCH'and sid is not None and sid==r['resolved_security_id']:return 'DIRECT_UNIQUE_NATIVE_TICKER'
 return r['identity_resolution']
rows=[];changed=0;source=[]
for f in sorted((ROOT/'facts').glob('*.parquet')):
 source.append({'path':str(f),'sha256':hashlib.sha256(f.read_bytes()).hexdigest()})
 for r in pq.read_table(f,columns=['parquet_physical_ordinal','native_security_id','resolved_security_id','identity_resolution']).to_pylist():
  fixed=normalize_identity_row(r);changed+=fixed!=r['identity_resolution'];rows.append({'parquet_physical_ordinal':r['parquet_physical_ordinal'],'identity_resolution_original':r['identity_resolution'],'identity_resolution_active':fixed})
assert len(rows)==50872 and changed==50820 and len({r['parquet_physical_ordinal']for r in rows})==len(rows)
pq.write_table(pa.Table.from_pylist(rows),P/'identity_context_overlay.parquet',compression='zstd')
for bad in [True,1.0,-1,'1.0','SHARADAR:01','SHARADAR:0']:
 try:canonical_native_id(bad)
 except ValueError:pass
 else:raise AssertionError('badIDaccepted')
assert canonical_native_id(107345)==canonical_native_id('SHARADAR:107345')
(P/'identity_repair_receipt.json').write_text(json.dumps({'status':'DERIVED_CONTEXT_ONLY_LOCAL_CACHE_REPAIR','source_typed_ID_type':'int64','oldbug':'compared integer native_security_id to namespaced string; 50820 falsemismatch','evidence_source_kernel':'Stage5 bounded_kernel.py53 native=int64; originaltyped/factsunchanged','rows':len(rows),'changed_derived_context':changed,'unresolved_unchanged':52,'nativeID_format_fixture_checks':7,'source_RG_rereads':0,'facts_before':source,'numeric_quality_time_source_columns_changed':0,'originalfailedpostcheck':'../postcheck.py.log'},ensure_ascii=False,indent=2)+'\n');print('IDENTITY_CONTEXT_REPAIR_LOCAL_ONLY',len(rows),changed)
