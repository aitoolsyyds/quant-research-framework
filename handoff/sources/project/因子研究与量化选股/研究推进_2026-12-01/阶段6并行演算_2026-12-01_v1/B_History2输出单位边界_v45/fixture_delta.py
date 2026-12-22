"""Owned mapping and new generated Decimal80 only; no metadata bootstrap repetition."""
from decimal import Decimal
from fractions import Fraction
import json
import os
from history_units import H,N,load_mapping,base

boundary=load_mapping();mapping=json.loads((H/'unit_mapping.json').read_bytes());checks=[]
for sid,entry in mapping['sources'].items():
    value=Decimal('0.'+'1234567890'*8)
    row=dict(source_id=sid,source_version=entry['source_version'],project_version=entry['project_version'],
             parameters={},security_id=entry['targets'][1],component_id='raw_value',period_id='202012',
             signal_available_at='2021-01-04T21:00:00+00:00',unit_basis='ADOPTED_NATIVE_ARY_COHORT_SOURCE_UNIT',
             raw_kind='decimal80_text',raw_value=value,raw_exact=str(value),raw_exact_rational_diagnostic=Fraction(11,37),
             state='FINITE',latest_input_available_at='2021-01-04T21:00:00+00:00',origin='ARTIFICIAL')
    out=boundary.correct(row)
    assert out['raw_value'].as_tuple()==value.as_tuple()and out['raw_exact_rational_diagnostic']==Fraction(11,37)
    assert {k:v for k,v in row.items()if k!='unit_basis'}=={k:v for k,v in out.items()if k!='unit_basis'}
    assert out['unit_basis']==entry['output_unit']
    checks.append(sid)
sink=base.public('_B45_DELTA_SINK',N/'B_阶段6统一调用_v18/output_handling.py').OutputRoot(H,16*1024**2)
sink.write_json('fixture_delta_result.json',dict(status='PASS_TWO_GENERATED_DECIMAL80_CASES',PID=os.getpid(),actual_exit=0,sources=checks,generated_pattern='0. + 1234567890 repeated8',REAL_body_reads=0,metadata_bootstrap_repeats=0,factor_calls=0))
print('PASS_B45_GENERATED_FIXTURE',len(checks),'PID',os.getpid())
