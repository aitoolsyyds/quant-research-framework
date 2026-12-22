"""Artificial Arrow batches only. No Stage5/source body or production writer launched."""
from pathlib import Path
from datetime import date,datetime,timezone
import json,sys,copy
sys.dont_write_bytecode=True
import pyarrow as pa
from run_cache import enrich,Meter,ScopeLimit
h=Path(__file__).resolve().parent;day=date(2020,1,2);close=datetime(2020,1,2,21,tzinfo=timezone.utc);available=datetime(2020,1,3,21,tzinfo=timezone.utc)
base={'native_security_id':[1,2],'security_id':['SHARADAR:1','SHARADAR:2'],'published_at':pa.nulls(2,pa.timestamp('ns','UTC')),'available_at':pa.nulls(2,pa.timestamp('ns','UTC')),'availability_model_id':['FIXTURE_MODEL']*2,'source_snapshot_id':['sharadar-full-history-2026-12-01-fixed-snapshot']*2,'date':[day]*2,'bar_close_at':[close]*2,'assumed_available_at':[available]*2,'field_issue_mask':pa.array([0,1<<3],pa.uint16()),'open':[10.,10.],'high':[11.,11.],'low':[9.,9.],'close':[10.,0.],'closeadj':[10.,10.],'volume':[0.,20.]};cal={day:(close,available)}
t=pa.table(base);out=enrich(t,{1,2},cal,'FIXTURE_MODEL');assert len(out)==2 and out['volume_finite_domain_ready'].to_pylist()==[True,True]and out['close_purpose_quality_ready'].to_pylist()==[True,False]and out['close_finite_domain_ready'].to_pylist()==[True,False]
cases=['zero_volume_valid','invalid_price_retained_and_masked','no_missing_imputation']
for name,change in [('wrong_identity',{'security_id':['SHARADAR:3','SHARADAR:2']}),('wrong_clock',{'assumed_available_at':[close]*2}),('actualtime_fabricated',{'published_at':[close]*2})]:
 bad=base.copy();bad.update(change)
 try:enrich(pa.table(bad),{1,2},cal,'FIXTURE_MODEL')
 except ScopeLimit:cases.append(name)
 else:raise AssertionError(name)
m=Meter({'actual_input_file_read_bytes':10,'physical_decoded_rows':1,'process_RSS_bytes':2**40});m.reserve(10);m.charge(10,{'fixture':True})
try:m.reserve(1)
except ScopeLimit:cases.append('byte_cap_before_read')
else:raise AssertionError('byte cap')
try:m.rows(2)
except ScopeLimit:cases.append('row_decode_cap')
else:raise AssertionError('decode cap')
(h/'fixture_result.json').write_text(json.dumps({'status':'PASS_8_ARTIFICIAL_FIXTURES_ONLY','cases':cases,'actual_price_body_reads':0,'production_run_started':False,'fixture_output_not_a_REAL_observation_claim':True},ensure_ascii=False,indent=2)+'\n');print('PASS',len(cases),'artificial fixtures; no source read')
