"""Freeze code, authorized prepared-file pins and the independent source-card contract."""
import ast
from pathlib import Path

from prepare import HERE, AUTH, AUTH_SHA, ALL_MONEY, dump, pin, plan_and_pins, require

a,plan,sample,_,pins=plan_and_pins()
names=('prepare.py','oracle.py','public_test.py','freeze_code.py')
for name in names:
    ast.parse((HERE/name).read_bytes())
public=(HERE/'public_attempt02.log').read_text()
require('PUBLIC_PASS checks=66 prepared_body_opens=0' in public,'PUBLIC_FIXTURE')
d96=Path(a['producer_public_manifest']['path']).parent
upstream = [d96/'source_windows.json',
            HERE.parent/'B_财报28完整月池事前独立预期_v96/prepare.py',
            HERE.parent/'B_财报28完整月池事前独立预期_v96/oracle.py',
            HERE.parent/'B_财报162四锚点独立真实预期_v60/independent_expectations.py']
controls = [pin(q) for q in upstream]
require(len(ALL_MONEY)==len(set(ALL_MONEY))==30 and set(plan['numeric_fields'])<=set(ALL_MONEY),
        'REUSABLE_SHARED_AMOUNT_FIELDS')
require(all(Path(q['path']).stat().st_size==q['bytes'] for q in pins),'PREPARED_MEMBER_SIZE')
known=[pin(HERE/name) for name in names]
control_bound=6*(sum(q['bytes'] for q in known+controls)+
                 sum(a[key]['bytes'] for key in ('producer_public_manifest','execution_plan','sample'))+
                 AUTH.stat().st_size+1_048_576)
require(control_bound<a['control_cap'],'CONTROL_BUDGET')
dump(HERE/'CODE_READY.json',dict(status='C102_CODE_INPUTS_AND_PUBLIC_TEST_FROZEN',
     authority_sha256=AUTH_SHA, code_pins=known, upstream_control_pins=controls,
     public_test=pin(HERE/'public_attempt02.log'), sample=sample, inputs=pins,
     numeric_fields=ALL_MONEY, planned_prepared_bytes=sum(x['bytes'] for x in pins),
     conservative_code_control_bytes=control_bound, production_result_opens=0, original_source_opens=0,
     experience_release='7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919',
     experience_revision=1, adopted_experience=['BASE-RESPONSE-STYLE']))
print(pin(HERE/'CODE_READY.json'))
