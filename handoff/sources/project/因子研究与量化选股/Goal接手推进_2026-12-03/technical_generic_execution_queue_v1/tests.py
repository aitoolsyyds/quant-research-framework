"""Artificial disjoint-range and evidence-idempotency checks; no formula/CLI run."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json,importlib.util
from prepare import partition
from evidence import HERE,GEN,need
_spec=importlib.util.spec_from_file_location('_owned_queue_runner_fixture',HERE/'run.py');_run=importlib.util.module_from_spec(_spec);_spec.loader.exec_module(_run)
frozen_pass=_run.frozen_pass;failure_kind=_run.failure_kind;failure_signature=_run.failure_signature

def main():
 scopes=json.loads((GEN/'PLAN.json').read_bytes())['scopes'];lanes=partition(scopes);ids=[{(s['bucket'],s['year']) for s in lane} for lane in lanes]
 need(len(ids[0])==len(ids[1])==480 and not ids[0]&ids[1] and len(ids[0]|ids[1])==960,'DISJOINT960_SCOPE_TEST')
 need(lanes[0][0]['bucket']==0 and lanes[0][0]['year']=='2010','FIRST_SCOPE_REUSE_ORDER')
 with TemporaryDirectory(dir=HERE,prefix='artificial_') as name:
  path=Path(name)/'PASSED.json';value=dict(status='ARTIFICIAL',keys=17)
  need(frozen_pass(path,value) is True and frozen_pass(path,value) is False,'IDEMPOTENT_EVIDENCE_REPLAY')
  try:frozen_pass(path,value|dict(keys=18))
  except ValueError:pass
  else:raise AssertionError('Changed evidence accepted')
 need(failure_kind(ValueError('PIN_DRIFT'))=='SYSTEMIC_CODE_OR_PIN_DRIFT_STOP_LANE','PIN_FAILURE_STOPS_LANE')
 need(failure_kind(ValueError('ANNUAL_OUTPUT_RSS_OR_DISK'))=='SCOPE_RESOURCE_FAILURE_PRESERVED','RESOURCE_FAILURE_NOT_FALSE_PASS')
 need(failure_signature(RuntimeError(json.dumps(dict(tail='Traceback pid10\nNameError: missing shared module',pid=10))))==failure_signature(RuntimeError(json.dumps(dict(tail='Traceback pid20\nNameError: missing shared module',pid=20)))),'REPEATED_CODE_FAILURE_SIGNATURE')
 result=dict(status='ARTIFICIAL_DISJOINT_SCOPE_AND_IDEMPOTENT_EVIDENCE_TESTS_PASSED',lanes=[480,480],scope_count=960,overlap=0,first0_2010_preserved=True,identical_pass_reused=True,changed_pass_rejected=True,pin_failure_stops_lane=True,resource_failure_preserved=True,formula_runs=0,original_cli_invoked=False,official_write=False)
 (HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
