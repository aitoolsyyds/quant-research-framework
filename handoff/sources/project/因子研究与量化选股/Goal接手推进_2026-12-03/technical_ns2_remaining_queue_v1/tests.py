"""Artificial actual child wait/proof tests only; never invoke production argv."""
from pathlib import Path
import sys,json,importlib.util,tempfile
HERE=Path(__file__).resolve().parent;sp=importlib.util.spec_from_file_location('_remaining_lane_tested',HERE/'run.py');q=importlib.util.module_from_spec(sp);sp.loader.exec_module(q)
checks=[];plan=q.doc(HERE/'PLAN.json');assert [tuple((x['bucket'],x['year'],x['native']))for x in plan['jobs']]==q.JOBS and plan['keys']==195288 and plan['samples']==24;checks.append('exact_three_disjoint_remaining_jobs')
root=q.first_acceptance(True);assert root['keys']==51192;checks.append('real_first_ROOT_acceptance_and_original_full_collector_recheck')
folder=HERE/'ARTIFICIAL_WAIT';folder.mkdir();original=q.argv
q.argv=lambda job,kind:[str(q.PYTHON),'-B','-c',"import time; print('ARTIFICIAL_NO_FACTOR'); time.sleep(0.2)"]
receipt=q.phase((0,'ARTIFICIAL',0),'native',folder,10);assert q.doc(q.checked(receipt['exit']))['native_exit']==0;checks.append('actual_artificial_PID_start_argv_wait0_receipt')
try:q.phase((0,'ARTIFICIAL',0),'native',folder,10)
except ValueError:checks.append('existing_launch_never_retried')
else:raise AssertionError()
failed=HERE/'ARTIFICIAL_FAILURE';failed.mkdir();q.argv=lambda job,kind:[str(q.PYTHON),'-B','-c',"import time;time.sleep(0.2);raise SystemExit(7)"]
try:q.phase((0,'ARTIFICIAL',0),'native',failed,10)
except ValueError:assert q.doc(failed/'native.exit.json')['native_exit']==7;checks.append('native_nonzero_preserved_not_accepted')
else:raise AssertionError()
try:q.receipt(failed,'native',q.argv(None,None))
except ValueError:checks.append('failed_receipt_not_skipped_as_complete')
else:raise AssertionError()
partial=HERE/'ARTIFICIAL_PARTIAL';partial.mkdir()
try:q.receipt(partial,'native',[])
except FileNotFoundError:checks.append('partial_missing_proof_rejected')
else:raise AssertionError()
q.argv=original
for job in q.JOBS:
 a=q.argv(job,'native');b=q.argv(job,'collect');assert Path(a[3])==q.V3/'run.py'and a[4]=='native'and Path(b[3])==q.V3/'collect.py';checks.append('original_exact_native_then_collector_argv:'+str(job))
assert not(HERE/'jobs').exists();print(json.dumps(dict(status='THREE_JOB_LANE_ARTIFICIAL_WAIT_AND_REAL_METADATA_TESTS_PASSED',checks=checks,count=len(checks),first_scope_recomputed=False,expected_recomputed=False,real_queue_started=False,factor_calls=0)))
