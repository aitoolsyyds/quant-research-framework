"""No yearly CLI: prove exact range, whole-year reuse, and partial preservation."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import run as r
p=r.HERE;queue=json.loads((p/'lane_0/QUEUE.json').read_bytes());assert [x['year'] for x in queue['scopes']]==list(map(str,range(2013,2026))) and sum(x['keys'] for x in queue['scopes'])==36789352 and len({x['write_path'] for x in queue['scopes']})==13
assert r.collector.c.verify_native.__code__.co_filename==str(r.collector.SOURCE) and r.collector.c.validate_counts.__code__.co_filename==str(r.collector.SOURCE)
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
# Real13-year metadata verifies the actual owners function returns year-specific paths.
for year in r.collector.YEARS:
 meta=r.YEAR/year;target=json.loads((meta/'TARGETS.json').read_bytes());mapping,terminals=r.collector.c.owners(year,target)
 assert set(mapping)==set(map(int,target['targets'])) and set(mapping.values())=={meta} and terminals==[(meta,'YEAR_NATIVE_EXPECTED_PRODUCED_CHECKED_NOT_POSTED')]
 assert all('/2012' not in str(x) for x in mapping.values())
# Exercise actual collect_year flow with real2013 metadata and synthetic complete-file presence.
# Stop at the expected phase sentinel, before any native payload validation or acceptance.
from unittest.mock import patch
c=r.collector.c;meta=r.YEAR/'2013';target=json.loads((meta/'TARGETS.json').read_bytes());scope=json.loads((meta/'SCOPE_READY.json').read_bytes());pre=json.loads((meta/'PRESPECIFIED_READY.json').read_bytes());mapping,terminals=c.owners('2013',target)
synthetic_terminal=dict(natives=len(mapping),keys=target['component_keys'],status='YEAR_NATIVE_EXPECTED_PRODUCED_CHECKED_NOT_POSTED',efficacy_authorized=False,effects=False)
original_is_file=Path.is_file;original_read=Path.read_bytes;expected_calls=[]
pretend={meta/'TERMINAL.json'}
for n in mapping:pretend.update([meta/f'CHECK_{n}.json',meta/'native'/str(n)/'check.exit.json',meta/'runs'/str(n)/'READY.json'])
def fake_exists(path):return True if path in pretend else original_is_file(path)
def fake_read(path):return json.dumps(synthetic_terminal).encode() if path==meta/'TERMINAL.json' else original_read(path)
def expected_gate(root,task,kind):
 expected_calls.append((root,task,kind));raise ValueError('SYNTHETIC_EXPECTED_NATIVE_FAILURE_MUST_PROPAGATE')
def native_must_not_run(*args):raise AssertionError('Native verifier ran before expected gate')
with patch.object(c,'metadata',lambda year:(meta,target,scope,pre,{},[],dict(keys=target['component_keys']),None)),patch.object(c,'phase',expected_gate),patch.object(c,'verify_native',native_must_not_run),patch.object(Path,'is_file',fake_exists),patch.object(Path,'read_bytes',fake_read):
 try:c.collect_year('2013')
 except ValueError as error:assert str(error)=='SYNTHETIC_EXPECTED_NATIVE_FAILURE_MUST_PROPAGATE'
 else:raise AssertionError('Expected native failure accepted')
assert expected_calls==[(meta,'scope','expected')]
result=dict(status='FUTURE44_13YEAR_RANGE_IDEMPOTENCY_AND_COLLECTOR_REUSE_FIXTURES_PASSED',years=13,keys=36789352,existing2012_excluded=True,whole_year_reused_without_cli=True,changed_evidence_rejected=True,partial_year_preserved_no_retry=True,original_native_full_artifact_and_dynamic_sample_checks_unchanged=True,real13year_owners_paths_checked=True,real2013_metadata_expected_phase_flow_sentinel_checked=True,expected_native_failure_propagates_before_native_validation=True,original_yearly_cli_invoked=False,production_runs=0,official_write=False)
(p/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
