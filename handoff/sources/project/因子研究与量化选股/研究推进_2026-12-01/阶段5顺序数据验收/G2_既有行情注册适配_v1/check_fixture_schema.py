"""Artificial one-row schema check only; no typed/raw data body read."""
import json
from pathlib import Path
import pyarrow as pa
from datetime import date,datetime,timezone
from legacy_stocks import LegacyStocks,RAW,COMMON
D=Path(__file__).resolve().parent;x=object.__new__(LegacyStocks);x.spec=json.loads((D/'source_descriptor.json').read_text());x.overlay={};x.candidates={}
a={'ticker':pa.array(['FIXTURE']),'date':pa.array([date(2020,1,2)],pa.date32()),'lastupdated':pa.array([date(2020,1,3)],pa.date32()),'source_row_id':pa.array([0],pa.int64()),'permaticker':pa.array([123],pa.int64()),'field_issue_mask':pa.array([0],pa.uint16()),'zero_volume':pa.array([True]),'bar_close_at':pa.array([datetime(2020,1,2,21,tzinfo=timezone.utc)],pa.timestamp('ns','UTC')),'available_at':pa.array([datetime(2020,1,3,21,tzinfo=timezone.utc)],pa.timestamp('ns','UTC'))}
a.update({k:pa.array([0.0 if k=='volume' else 10.0]) for k in ['open','high','low','close','volume','closeadj','closeunadj']})
t=x._logical(pa.table(a),False,RAW+COMMON)
assert t.column_names==RAW+COMMON and t['available_at'].null_count==t['published_at'].null_count==1
assert t['native_security_id'][0].as_py()==123 and t['candidate_native_security_id'].null_count==1
assert t['source_row_group'][0].as_py()==0 and t['source_row_offset'][0].as_py()==0
result={'status':'PASS_ARTIFICIAL_ALL_FIELDS_SCHEMA','fixture_not_real_observation':True,'raw_or_typed_body_read':False,'fields':{f.name:str(f.type) for f in t.schema}}
(D/'fixture_schema.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps({'status':result['status'],'fields':len(t.column_names)}))
