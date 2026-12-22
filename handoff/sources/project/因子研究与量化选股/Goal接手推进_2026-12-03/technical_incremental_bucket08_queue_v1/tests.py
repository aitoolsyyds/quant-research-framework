"""Artificial reuse/idempotency over unchanged execute_scope; no CLI action."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import run as q
HERE=q.HERE
plan=json.loads((HERE/'lane_0/QUEUE.json').read_bytes());assert len(plan['scopes'])==16 and sum(x['keys'] for x in plan['scopes'])==60588576 and all(x['bucket']==8 for x in plan['scopes']);assert len({x['write_path'] for x in plan['scopes']})==16 and plan['scopes'][0]['year']=='2010'
m=q._m;names=['existing_state','verify_expected','verify_native','verify_scope','verify_release','action'];saved={n:getattr(m,n) for n in names};actions=[];verified=[]
try:
 with TemporaryDirectory(dir=HERE,prefix='artificial_reuse_') as folder:
  root=Path(folder);own=root/'owned';own.mkdir();receipts=root/'receipts';receipts.mkdir()
  for n in [122760,123400]:(own/f'CHECK_{n}.json').write_text('{}')
  item=dict(bucket=8,year='2010',write_path=str(own),keys=17)
  m.existing_state=lambda _: 'EXPECTED_VERIFIED';m.verify_expected=lambda _: (None,None,dict(targets={'122760':[],'123400':[]}));m.verify_release=lambda:None
  m.verify_native=lambda _,n,context:verified.append(n)
  passed=dict(status='ARTIFICIAL_CLOSED_SCOPE',samples=8,natives=2,keys=17);m.verify_scope=lambda _:passed
  def reject_action(*args):actions.append(args);raise AssertionError('Existing expected/check must never invoke CLI')
  m.action=reject_action
  one=m.execute_scope(root/'attempt',item,receipts);two=m.execute_scope(root/'attempt2',item,receipts)
  assert not actions and one['reused_natives']==two['reused_natives']==[122760,123400] and one['computed_this_attempt']==two['computed_this_attempt']==[] and one['evidence']==two['evidence']
  before=(receipts/'PASSED.json').read_bytes()
  try:m.frozen_pass(receipts/'PASSED.json',passed|dict(keys=18))
  except ValueError:pass
  else:raise AssertionError('Changed pass silently accepted')
  assert (receipts/'PASSED.json').read_bytes()==before
  m.existing_state=lambda _: 'INCOMPLETE_OR_FAILED_EXPECTATION_PRESERVE'
  try:m.execute_scope(root/'attempt3',item,receipts)
  except m.ScopeFailure:pass
  else:raise AssertionError('Incomplete expectation retried')
finally:
 for name,value in saved.items():setattr(m,name,value)
assert m.failure_kind(ValueError('PIN_DRIFT'))=='SYSTEMIC_CODE_OR_PIN_DRIFT_STOP_LANE';assert m.failure_kind(ValueError('ANNUAL_OUTPUT_RSS_OR_DISK'))=='SCOPE_RESOURCE_FAILURE_PRESERVED'
assert m.failure_signature(RuntimeError(json.dumps(dict(tail='Traceback pid10\nNameError: shared code broken'))))==m.failure_signature(RuntimeError(json.dumps(dict(tail='Traceback pid20\nNameError: shared code broken'))))
assert m.execute_scope.__code__.co_filename==str(q.SHARED/'run.py')
result=dict(status='INCREMENTAL16_ARTIFICIAL_RANGE_IDEMPOTENCY_REUSE_TESTS_PASSED',scopes=16,lane_count=1,keys=60588576,unchanged_execute_scope=True,verified_expected_and_natives_not_recomputed=True,identical_pass_reused=True,changed_pass_rejected_unchanged=True,incomplete_expected_not_retried=True,systemic_pin_stop_policy_preserved=True,repeated_failure_signature_preserved=True,original_cli_invoked=False,production_runs=0,official_write=False)
(HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
