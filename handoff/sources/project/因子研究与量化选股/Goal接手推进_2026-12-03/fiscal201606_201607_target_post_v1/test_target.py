"""Original transaction exercised only on new three-file fixture copies."""
from pathlib import Path
from copy import deepcopy
from types import FunctionType
import json,tempfile
import target as t

def rejects(fn):
 try:fn()
 except (AssertionError,ValueError):return
 raise AssertionError('NEGATIVE_WAS_ACCEPTED')
def isolated_test():
 f=t.collect_target();original={n:t.pin(t.v1.evidence.CTL/n)for n in t.L.NAMES};changes=t.projected_changes(f['target']);checks=[]
 rejects(lambda:changes(t.H,deepcopy(f['official']),[f['target']|dict(task_id='foreign')]));checks.append('foreign_target_rejected')
 rejects(lambda:t.same_record(f['target'],f['target']|dict(structure_keys=0)));checks.append('prior_record_drift_rejected')
 rejects(lambda:t.project_issues([dict(task_id=t.TASK,code='TASK_NOT_ACCEPTED')],{},{}));checks.append('target_exception_rejected')
 rejects(lambda:t.project_issues([dict(task_id='future',code='SOURCE_DRIFT')],{},{}));checks.append('unrelated_real_error_not_erased')
 with tempfile.TemporaryDirectory(prefix='ledger_fixture_',dir=t.H)as tmp:
  root=Path(tmp);ctl=root/'ctl';work=root/'work';ctl.mkdir();work.mkdir()
  for n,b in f['official']['raw'].items():(ctl/n).write_bytes(b)
  before=deepcopy(f['official']);seen=[];tx=FunctionType(t.L.commit.__code__,t.L.commit.__globals__|dict(changes=changes))
  with t.L.writer(work):
   assert t.L.recover(ctl,work)is None
   added=tx(ctl,work,deepcopy(before),[f['target']],before_replace=lambda n:seen.append(n));assert added==[t.TASK]and set(seen)==set(t.L.NAMES)
   after={n:(ctl/n).read_bytes()for n in t.L.NAMES};delta=t.difference(before,after,added,f['target'])
   replay=deepcopy(before);replay.update(raw=after,index=t.doc_bytes(after[t.L.INDEX]),progress=t.doc_bytes(after[t.L.PROGRESS]));replay['official']|={p:r['keys']for p,r in f['target']['months'].items()}
   assert tx(ctl,work,replay,[f['target']],before_replace=lambda n:None)==[] and all((ctl/n).read_bytes()==after[n]for n in t.L.NAMES)
  checks.extend(['original_writer_recover_commit_on_fixture','all_three_before_replace_callbacks','exact_pair_delta','prior_30_pair_records_unchanged','replay_no_writes'])
  p=root/'source';p.write_bytes(b'old');stats={};t.closure(t.pin(p),stats);p.write_bytes(b'new');rejects(lambda:t.recheck(stats));checks.append('source_stat_drift_rejected')
 assert {n:t.pin(t.v1.evidence.CTL/n)for n in t.L.NAMES}==original,'REAL_LEDGER_CHANGED_DURING_FIXTURE'
 return dict(status='READONLY_COLLECTION_AND_ISOLATED_ORIGINAL_TRANSACTION_TESTS_PASSED',checks=checks,delta=delta,prior_count=len(f['prior']),issues_preserved=len(f['unrelated_issues']),real_ledger_unchanged=True,real_post=False)
def main():
 with t.L.writer(t.v1.previous.WORK):return isolated_test()
if __name__=='__main__':
 r=main();(t.H/'TEST_RESULTS.json').write_text(json.dumps(r,indent=2)+'\n');print(json.dumps(r))
