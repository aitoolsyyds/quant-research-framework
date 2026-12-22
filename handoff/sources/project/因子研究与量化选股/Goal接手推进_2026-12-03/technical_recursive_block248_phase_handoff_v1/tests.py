"""Pure manifest guards only; no phase, process spawn or numerical calls."""
from pathlib import Path
import copy,json
import run
H=Path(__file__).resolve().parent;p=dict(days=['2024-12-30','2024-12-27','2024-12-26']);r=dict(status='THREE_DATES_RECURSIVE321_CANONICAL_SINK_COMPLETE_PENDING_COLD_STORAGE_NOT_FULL_BLOCK',keys=321,original_numeric_samples=0,same_runtime_and_pool=True,book_constructed=False,cold_QA_called=False,days=[dict(day=d)for d in p['days']]);days=[dict(day=d,keys=107,original_numeric_samples=0)for d in p['days']];run.manifest_contract(p,r,days);checks=['complete_exact321_pass']
for name,result,records in [('missing_day',r,days[:2]),('wrong_total',r|dict(keys=320),days),('wrong_order',r,list(reversed(days))),('cold_QA_overlap',r|dict(cold_QA_called=True),days),('fake_gold',r|dict(original_numeric_samples=3),days)]:
 try:run.manifest_contract(p,result,records)
 except ValueError:checks.append(name)
 else:raise AssertionError(name)
with(H/'TEST_RESULT.json').open('x')as f:json.dump(dict(status='PURE_COMPUTE_TO_STORAGE_GUARDS_PASS_NO_EXECUTION',checks=checks,phase_calls=0,factor_calls=0),f,indent=2)
print(json.dumps(dict(status='PASS',checks=len(checks),phase_calls=0)))
