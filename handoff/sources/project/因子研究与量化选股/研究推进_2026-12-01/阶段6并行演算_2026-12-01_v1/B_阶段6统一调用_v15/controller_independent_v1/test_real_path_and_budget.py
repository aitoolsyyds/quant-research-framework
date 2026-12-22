from pathlib import Path
from unittest.mock import patch
import sys,json,os
from api import H
from new8_components import restored_import_path,scoped_import_path
from new8_real_input import Input
from new8_real_dispatch import aggregate_payload_bound
from worker_binding import current_worker
before=list(sys.path)
@scoped_import_path
def success():sys.path.insert(0,'SYNTHETIC_HELPER');return 17
assert success()==17 and sys.path==before
# Exercise actual fiscal method, stop at public module loader before any input body.
with patch('new8_real_input.load',side_effect=RuntimeError('PUBLIC_PRE_BODY_SENTINEL')):
 try:Input.__new__(Input).fiscal()
 except RuntimeError as e:assert str(e)=='PUBLIC_PRE_BODY_SENTINEL'
 else:raise AssertionError('failure missing')
assert sys.path==before
worker=current_worker('_B15_final_absolute_worker');assert Path(worker.__file__).resolve()==H/'worker.py'
proposal=json.loads((H/'new8_exact_input_budget_proposal.json').read_text());groups=['D24_SHARED_NATIVE_COHORT_INDEX','HT_MAMA_SHARED_FULL_STATE_V19','D26_SHARED_MONTHLY_TARGET_CONTEXT'];aggregate=aggregate_payload_bound(proposal,groups,50331648);assert aggregate['files']==425 and aggregate['bytes']==42196396
try:aggregate_payload_bound(proposal,groups,42196395)
except ValueError as e:assert str(e)=='NEW8_THREE_GROUP_AGGREGATE_PAYLOAD_BUDGET'
else:raise AssertionError('batch budget missing')
p=H/'controller_independent_v1/real_path_and_budget';p.mkdir(parents=True,exist_ok=True);(p/'result.json').write_text(json.dumps(dict(status='PASS_PUBLIC_PATH_AND_BATCH_BUDGET',PID=os.getpid(),checks=5,aggregate=aggregate,actual_private_payload_reads=0,sys_path_restored_success_and_actual_fiscal_failure=True,actual_worker=str(Path(worker.__file__).resolve())),indent=2)+'\n');print('PASS_PATH_BATCH',5)
