"""Actual C81 mathematical call against accepted v2 endpoint artifact."""
from pathlib import Path
from decimal import Decimal,localcontext
from fractions import Fraction
from dataclasses import asdict
import hashlib,json,time
import pyarrow.parquet as pq
from api import Registry,calculate,canonical
from test_groups import assert_exact_keys
H=Path(__file__).resolve().parent
start=time.monotonic();r=Registry();sid='FORMULAIC101:037';rec=r.data['records'][sid];route=next(x for x in rec['routes']if x['kind']=='cross037');g=r.data['groups'][route['group']]
call=r.call(sid,source_version=rec['source_version'],project_version=route['project_version'],input_basis=route['input_basis'],parameters=route['parameters'],variant_key=route['variant_key'])
from api import calculate_batch
actual,receipts=calculate_batch([call],registry=r)
expected=pq.read_table(g['expected_output']['path']).to_pylist()
assert_exact_keys([(sid,x['security_id'],'202012',x['project_version'])for x in expected],[(x.source_id,x.security_id,x.period_id,x.project_definition_version)for x in actual]);e={x['security_id']:x for x in expected}
for x in actual:
 b=e[x.security_id];assert x.value_status==b['value_status'];assert (x.raw_value is None)==(b['raw']is None)
 if b['raw_exact_fraction']is not None:
  f=Fraction(b['raw_exact_fraction'])
  with localcontext()as ctx:
   ctx.prec=100;v=Decimal(f.numerator)/Decimal(f.denominator);assert abs(x.raw_value-v)<Decimal('1e-78')
 assert x.input_manifest_hash==g['input_manifest_binding']['sha256'];assert x.signal_available_at==b['signal_available_at']
 assert x.latest_input_available_at<=x.signal_available_at
cap=json.loads((H/'capabilities.json').read_text());cap[g['group']]=dict(status='PASS',source_ids=[sid],rows=len(actual),exact_keyset_equal=True,keys_unique=True,input_manifest_sha256=g['input_manifest_binding']['sha256'],worker_sha256=hashlib.sha256((H/'worker.py').read_bytes()).hexdigest(),api_sha256=hashlib.sha256((H/'api.py').read_bytes()).hexdigest());(H/'capabilities.json').write_text(json.dumps(cap,ensure_ascii=False,indent=2)+'\n')
(H/'cross037_outputs.json').write_text(json.dumps([asdict(x)for x in actual],ensure_ascii=False,indent=2,default=str)+'\n');(H/'cross037_receipts.json').write_text(json.dumps(receipts,ensure_ascii=False,indent=2)+'\n')
result=dict(status='PASS',source_id=sid,rows=len(actual),finite=sum(x.raw_value is not None for x in actual),NULL=sum(x.raw_value is None for x in actual),exact_keyset_equal=True,exact_fraction_comparison_tolerance='1e-78',seconds=time.monotonic()-start,scope='existing accepted checkpoint+source v2 pure kernel; no new formula or original body scan',missing_reason_limit='NPZ accepted combined NaN masks; no invented detailed original quality reasons')
(H/'cross037_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))
