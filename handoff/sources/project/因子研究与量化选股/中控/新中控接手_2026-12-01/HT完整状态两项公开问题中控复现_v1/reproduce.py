from pathlib import Path
from fractions import Fraction as F
import sys,json,hashlib
H=Path(__file__).resolve().parent;P=Path.cwd()/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_HT_MAMA完整状态_v17/public_review';sys.path.insert(0,str(P));import full_state as t
from arithmetic import I,S
before={str(p):hashlib.sha256(p.read_bytes()).hexdigest()for p in P.glob('*.py')}
radius=((F(1,10**12)+F(1,10**10))*S).__floor__();box=I(S-radius,S+radius);record=t.numeric(box);lo,hi=box.fractions();actual=abs(F(record['raw'])-lo);limit=F(1,10**12)+F(1,10**10)*abs(lo)
assert record['status']=='CERTIFIED'and actual>limit
try:t.projection([I.point(1e308)]*6,6)
except OverflowError as e:err=str(e)
else:raise AssertionError('EXPECTED_RANGE_ERROR_NOT_OBSERVED')
assert before=={str(p):hashlib.sha256(p.read_bytes()).hexdigest()for p in P.glob('*.py')}
r=dict(status='ROOT_REPRODUCED_TWO_PUBLIC_COMPONENT_ISSUES_NOT_REAL_IMPACT_CLAIM',cases=[dict(id='D25-NUMERIC-TOL-BASIS-001',old_status=record['status'],actual_error=str(actual),true_endpoint_scaled_limit=str(limit),violates=True),dict(id='D25-DOMAIN-FLOAT-RANGE-002',input='six finitepositivebinary64 1e308',exception='OverflowError',message=err)],source_code_unchanged=True,paid_or_realdata_reads=0,source_pins=before)
(H/'result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(dict(status=r['status'],cases=[x['id']for x in r['cases']],real_data_reads=0),ensure_ascii=False))
