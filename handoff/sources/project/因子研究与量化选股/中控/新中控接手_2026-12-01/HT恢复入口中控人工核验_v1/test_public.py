from pathlib import Path
from datetime import date,datetime
from unittest.mock import patch
import hashlib,json,os
import pyarrow as pa
import ht_recovery as h
H=Path(__file__).resolve().parent;checks=[];ds=[date(1997,12,31),date(2018,1,2),date(2020,12,31)];labels=[x.isoformat()for x in ds];contract=dict(native_ids=[107345,108317,108939],sessions_per_native=3,total_grid_rows=9,first_session=labels[0],last_session=labels[-1],registered_seed_starts=labels[:2],calendar_axis_sha256=hashlib.sha256(json.dumps(labels,separators=(',',':')).encode()).hexdigest());r=h.Registry();calls=h.exact_calls(r);assert len(calls)==8
outputs=[]
for datatype in [pa.date32(),pa.date64(),pa.timestamp('us')]:
 values=pa.array([datetime.combine(x,datetime.min.time())for x in ds]if pa.types.is_timestamp(datatype)else ds,type=datatype).to_pylist();assert [h.grid.observation_date(x)for x in values]==ds
 rows=[dict(native_security_id=pid,session_date=x,source_observation_present=False,field_issue_mask=None,assumed_available_at=None,published_at=None,available_at=None,close=None,parquet_physical_ordinal=None)for pid in contract['native_ids']for x in values]
 with patch.object(h,'ht_components',side_effect=AssertionError('ARTIFICIAL_MISSING_PREFIX_MUST_NOT_COMPUTE')):
  out,proofs,keys=h.compute_prepared(rows,calls,r,contract,datetime.fromisoformat(h.SCOPE['signal_at']))
 assert len(out)==36 and all(x['raw_value']is None for x in out);outputs.append(out);checks.append('actual36component_assembly_'+str(datatype))
assert outputs[0]==outputs[1]==outputs[2];checks.append('date32_date64_timestamp_exact_equal')
for label,scope,execution in [('wrong_period',dict(h.SCOPE,period_id='202013'),{}),('no_authority',h.SCOPE,dict(artifact_root=str(H/'never'),authorization=dict(path=str(H/'fake.json'),bytes=0,sha256='0'*64),resume=False))]:
 with patch.object(h.Input,'ht',side_effect=AssertionError('ZERO_PRIVATE_READ_EXPECTED')):
  try:h.preflight(calls,scope,execution)
  except ValueError:checks.append(label+'_before_body')
  else:raise AssertionError(label)
(H/'public_result.json').write_text(json.dumps(dict(status='PASS_CODE_ONLY_ARTIFICIAL_NO_HT_REAL_MATH',PID=os.getpid(),checks=checks,rows_per_datatype=36,source_fields_origin='ARTIFICIAL missing fixtures; registered native labels test key assembly only',REAL_payload_reads=0,HT_numerical_calls=0),ensure_ascii=False,indent=2)+'\n');print('PASS_HT_RECOVERY_PUBLIC',len(checks))
