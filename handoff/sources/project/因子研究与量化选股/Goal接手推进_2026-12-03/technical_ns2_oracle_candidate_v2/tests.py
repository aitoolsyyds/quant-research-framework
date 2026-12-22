"""Synthetic input-reader and metadata tests only; no real oracle/main/window math."""
from pathlib import Path
from datetime import date,datetime,timezone
from copy import deepcopy
from types import SimpleNamespace
import json,hashlib,importlib.util
import pyarrow as pa
import pyarrow.parquet as pq
import reader,bind_expected
H=Path(__file__).resolve().parent;N=641563
MASKS=dict(open=897,high=898,low=900,close=776,closeadj=800,closeunadj=832,volume=784)
rows=[]
for j in range(2):
 r=dict(native_security_id=N,ticker='BKHA',date=date(2024,5,13+j),source_row_id=90+j,original_row_group=0,original_row_offset=90+j,source_namespace_id=2,carrier_row_group=0,carrier_row_offset=j,carrier_physical_ordinal=10+j,field_issue_mask=8 if j==0 else 0,source_lastupdated_date=date(2024,5,15),assumed_available_at=datetime(2024,5,14+j,20,tzinfo=timezone.utc),published_at=None,available_at=None,ordinary_observation_ready=True)
 for f,m in MASKS.items():r[f]=None if f=='close'and j==0 else 10.0;r[f+'_purpose_quality_ready']=(r['field_issue_mask']&m)==0;r[f+'_domain_ready']=None if r[f]is None else True
 rows.append(r)
refs=json.loads((H/'SOURCE_PINS.json').read_text());p=Path(refs['independent_digest']['path']);spec=importlib.util.spec_from_file_location('_independent_reader_original_c89_fixture',p);frame=importlib.util.module_from_spec(spec);spec.loader.exec_module(frame)
fixture=H/'ARTIFICIAL_INPUTS';fixture.mkdir()
class Plan:
 MIB=1<<20;BODY_CAP=8<<20
 def __init__(self):self.reads=[]
 def need(self,ok,msg):
  if not ok:raise ValueError(msg)
 def read(self,path,ref,**kw):
  raw=Path(path).read_bytes();assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256'];self.reads.append(str(path));return raw,ref
 def peak_rss(self):return 0 # not a measurement claim: artificial contract stub

def make(data,label):
 types={}
 for name in data[0]:
  if name in['date','source_lastupdated_date']:types[name]=pa.date32()
  elif name in['published_at','available_at','assumed_available_at']:types[name]=pa.timestamp('ns',tz='UTC')
  elif name=='ticker':types[name]=pa.string()
  elif name=='source_namespace_id':types[name]=pa.uint8()
  elif name=='field_issue_mask':types[name]=pa.uint16()
  elif name.endswith(('_purpose_quality_ready','_domain_ready'))or name=='ordinary_observation_ready':types[name]=pa.bool_()
  elif name in MASKS:types[name]=pa.float64()
  else:types[name]=pa.int64()
 t=pa.Table.from_pylist(data,schema=pa.schema(list(types.items())));path=fixture/(label+'.parquet');pq.write_table(t,path);raw=path.read_bytes();ref=dict(path=str(path.resolve()),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest());hash_=frame.frame_digest(t)
 facts=[dict(native=N,date=r['date'].isoformat(),namespace=2,role='COMMON_INSTRUMENT_FIXED_SNAPSHOT_CONFIRMED',ordinary_ready=True,ordinary_evidence_uris=['file:///ARTIFICIAL/class#row0'],source_carrier_uri='file:///ARTIFICIAL/source#row0',locator='A61_REAL_NS2:'+':'.join(f'{k}={v}'for k,v in zip(reader.AXES,(2,N,0,j,10+j,0,90+j,90+j))))for j,r in enumerate(rows)]
 part=dict(native=N,facts=ref,rows=2,hash=hash_,day_start='2024-05-13',day_end='2024-05-14');binding=reader.Binding(facts,{N:part},[0,1000],{N:'2024-05-13'},origin='ARTIFICIAL_NS2_READER_FIXTURE')
 window=dict(path=ref['path'],cache_row_group=0,rows=2,hash=hash_,part_sha256=ref['sha256'],day_start='2024-05-13',day_end='2024-05-14',source_group=0)
 index=dict(observations={str(N):dict(windows=[window])},natives_without_observations=[],source_carriers={'2:0':dict(start=10,rows=2)})
 return binding,dict(parts=[ref],qual_npz=dict(bytes=1)),index
plan=dict(coordinates=[dict(native=N,day='2024-05-14')],indexed_first_physical_by_target={str(N):'2024-05-13'});clocks={r['date'].isoformat():r['assumed_available_at']for r in rows};checks=[]
binding,meta,index=make(rows,'good');fetched,ledger=reader.read_selected(Plan(),binding,meta,plan,index,clocks,frame);assert fetched[N]['2024-05-13']['close']is None and len(fetched[N])==2;checks.append('bad_null_first_common_is_not_compressed_or_filled')
def reject(name,data):
 b,m,i=make(data,name)
 try:reader.read_selected(Plan(),b,m,plan,i,clocks,frame)
 except(ValueError,KeyError):checks.append(name)
 else:raise AssertionError(name)
reject('namespace1_rejected_even_with_new_fixture_hash',[dict(rows[0],source_namespace_id=1),rows[1]])
reject('ordinary_evidence_flag_cannot_be_null',[dict(rows[0],ordinary_observation_ready=None),rows[1]])
reject('source_ordinal_not_invented',[dict(rows[0],source_row_id=91),rows[1]])
reject('carrier_axis_must_match_original_source',[dict(rows[0],carrier_physical_ordinal=11),rows[1]])
reject('model_clock_wrong',[dict(rows[0],assumed_available_at=datetime(2024,5,13,20,tzinfo=timezone.utc)),rows[1]])
reject('actual_available_must_remain_null',[dict(rows[0],available_at=rows[0]['assumed_available_at']),rows[1]])
core=SimpleNamespace(valid_close=lambda d,o,c,t:('SOURCE_NULL',None)if o[d]['close']is None else('FINITE',o[d]['close']))
leaf=reader.independent_leaf(Plan(),N,'2024-05-13',fetched[N],clocks,clocks['2024-05-14'],core);assert leaf[3]=='SOURCE_NULL'and leaf[1].startswith('B54_REAL:NS2:P:2:641563:0:0:10:0:90:90:');checks.append('independent_leaf_namespace_and_eight_axes')
# Metadata split and supplemental selection do not inspect synthetic or real quotes.
full=json.loads((H/'PLAN.json').read_text());cases=0
for item in full['records']:
 sets=[]
 for mode in['ns1','ns2']:
  own=Path(item['paths'][mode]['own']);target=json.loads((own/'TARGETS.json').read_text());pre=json.loads((own/'PRESPECIFIED_READY.json').read_text());sets.append({(n,d)for n,ds in target['targets'].items()for d in ds});cases+=pre['sample_cases']
  assert hashlib.sha256(json.dumps(target['targets'],sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()==pre['target_sha256']
  m=bind_expected.bound(own);assert m.YEAR==item['year']and m.BUCKET==item['bucket'] # build/import only, never m.main()
  assert not(own/'QUOTE_READ_STARTED.json').exists()and not(own/'EXPECTED_READY.json').exists()
 assert not sets[0]&sets[1]and item['last_qualified_date']==max(d for n,d in sets[1]);assert item['supplemental_cases']==4
checks.append('eight_split_bindings_original236_plus_root16_equal252')
assert cases==252 and full['unclaimed_numeric_components']==312
# Rebind original numerical derive code without calling it. Only dependency leaf differs.
ns2own=Path(full['records'][0]['paths']['ns2']['own']);pm,om=bind_expected.independent_modules(ns2own)
import ast,types
original_code=Path(refs['original_oracle']['path']).read_text();node=next(n for n in ast.parse(original_code).body if isinstance(n,ast.FunctionDef)and n.name=='derive')
compiled=compile(ast.fix_missing_locations(ast.Module(body=[node],type_ignores=[])),refs['original_oracle']['path'],'exec')
source_derive=next(x for x in compiled.co_consts if isinstance(x,types.CodeType)and x.co_name=='derive')
assert om.derive.__code__.co_code==source_derive.co_code;checks.append('original_numerical_derive_bytecode_unchanged_not_called')
with(H/'TEST_RESULT.json').open('x')as f:json.dump(dict(status='INDEPENDENT_READER_ARTIFICIAL_AND8_METADATA_BINDINGS_PASSED',checks=checks,synthetic_input_rows=2,real_quote_reads=0,numeric_oracle_calls=0,factor_calls=0,numeric_case_plan=252,unclaimed_numeric_components=312,formal_credit=0),f,ensure_ascii=False,indent=2)
print(json.dumps(dict(checks=len(checks),numeric_oracle_calls=0,factor_calls=0,numeric_case_plan=252)))
