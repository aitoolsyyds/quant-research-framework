"""No yearly CLI: prove exact range, whole-year reuse, and partial preservation."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import run as r
p=r.HERE;queue=json.loads((p/'lane_0/QUEUE.json').read_bytes());assert [x['year'] for x in queue['scopes']]==list(map(str,range(2013,2026))) and sum(x['keys'] for x in queue['scopes'])==36789352 and len({x['write_path'] for x in queue['scopes']})==13
assert r.collector.c.verify_native.__code__.co_filename==str(r.collector.SOURCE) and r.collector.c.validate_counts.__code__.co_filename==str(r.collector.SOURCE) and r.collector.c.collect_year.__code__.co_filename==str(r.collector.SOURCE)
assert r.collector.c.metadata.__globals__['FUTURE_YEARS']==r.collector.YEARS and r.collector.c.owners.__globals__['FUTURE_YEARS']==r.collector.YEARS
original_action=r.q.action;original_verify=r.collector.verify_year;actions=[]
try:
 with TemporaryDirectory(dir=p,prefix='artificial_year_') as folder:
  root=Path(folder);own=root/'2013';own.mkdir();receipts=root/'receipts';receipts.mkdir();(own/'TERMINAL.json').write_text('{}');evidence=root/'synthetic_evidence.json';evidence.write_text('{}')
  item=dict(year='2013',bucket=44,keys=17,write_path=str(own));r.collector.verify_year=lambda y:(dict(prespecified_cases=4,natives=1,evidence=r.pin(evidence)),None)
  def rejected_action(*args):actions.append(args);raise AssertionError('Passed year must not run CLI')
  r.q.action=rejected_action
  one=r.execute_scope(root/'attempt',item,receipts);two=r.execute_scope(root/'attempt2',item,receipts);assert not actions and one['reused_whole_year'] and two['reused_whole_year'] and one['evidence']==two['evidence']
  baseline=(receipts/'PASSED.json').read_bytes();assert r.q.frozen_pass(receipts/'PASSED.json',r.verified_result(item)) is False
  try:r.q.frozen_pass(receipts/'PASSED.json',r.verified_result(item)|dict(keys=18))
  except ValueError:pass
  else:raise AssertionError('Changed evidence accepted')
  assert (receipts/'PASSED.json').read_bytes()==baseline
  partial=root/'2014';partial.mkdir();(partial/'writer.lock').write_text('');item2=item|dict(year='2014',write_path=str(partial))
  try:r.execute_scope(root/'attempt3',item2,receipts)
  except r.q.ScopeFailure:pass
  else:raise AssertionError('Partial fresh-only annual scope was retried')
  assert not actions
finally:r.q.action=original_action;r.collector.verify_year=original_verify
assert r.q.failure_kind(ValueError('PIN_DRIFT'))=='SYSTEMIC_CODE_OR_PIN_DRIFT_STOP_LANE'
result=dict(status='FUTURE44_13YEAR_RANGE_IDEMPOTENCY_AND_COLLECTOR_REUSE_FIXTURES_PASSED',years=13,keys=36789352,existing2012_excluded=True,whole_year_reused_without_cli=True,changed_evidence_rejected=True,partial_year_preserved_no_retry=True,original_native_full_artifact_and_dynamic_sample_checks_unchanged=True,original_yearly_cli_invoked=False,production_runs=0,official_write=False)
(p/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
