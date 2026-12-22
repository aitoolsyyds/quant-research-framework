"""Artificial Arrow buffers only: A68 overlay hash == C89 generic full-frame hash."""
from pathlib import Path
import importlib.util,json
from datetime import date,datetime,timezone
import pyarrow as pa
HERE=Path(__file__).resolve().parent;NUM=HERE.parents[1]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
a=load(NUM/'A_MONTH61校准输入物化_v68/projection_domain.py','_metadata_a68_hash');c=load(NUM/'C_D77两桶缓存独验准备_v89/verify_frame.py','_metadata_c89_hash')
t=pa.table(dict(native_security_id=pa.array([641563,641563],pa.int64()),source_namespace_id=pa.array([2,2],pa.uint8()),ticker=['BKHA',None],date=pa.array([date(2024,5,13),date(2024,5,14)],pa.date32()),source_row_id=pa.array([123,456],pa.int64()),value=pa.array([-0.0,None],pa.float64()),assumed_available_at=pa.array([datetime(2024,5,14,20,tzinfo=timezone.utc),None],pa.timestamp('ns',tz='UTC')),ordinary_observation_ready=pa.array([True,None],pa.bool_())))
assert a.exact_hash(t)==c.frame_digest(t)
changed=t.set_column(t.schema.get_field_index('source_namespace_id'),'source_namespace_id',pa.array([1,1],pa.uint8()))
assert c.frame_digest(changed)!=c.frame_digest(t)
with (HERE/'HASH_CONTRACT_TEST.json').open('x')as f:json.dump(dict(status='ARTIFICIAL_HASH_WIRE_EQUIVALENCE_AND_NAMESPACE_BIT_SENSITIVITY_PASSED',real_quote_reads=0,hash_equality_does_not_certify_real_overlay_rows=True,formula_calls=0,formal_credit=0),f,indent=2)
print('Artificial A68/C89 hash equivalence passed; no quote payload opened.')
