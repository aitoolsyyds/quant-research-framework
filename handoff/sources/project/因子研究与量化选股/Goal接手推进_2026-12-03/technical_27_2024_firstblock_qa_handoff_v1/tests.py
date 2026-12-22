"""Pure handoff state/receipt guards, no waiting, subprocess, producer or QA."""
import copy,json
from pathlib import Path
import run
H=Path(__file__).resolve().parent
b=dict(driver=dict(pid=1,identity=[1,'parent']),native=dict(pid=2,identity=[2,'child']))
zero=dict(source='OWN_SUBPROCESS_WAIT',native_exit=0,reason=None);checks=[]
def reject(name,fn):
 try:fn()
 except ValueError as e:checks.append(dict(check=name,error=str(e)));return
 raise AssertionError('EXPECTED_REJECTION:'+name)
assert run.state(b,None,None,True,zero,0)=='READY';checks.append(dict(check='both_gone_complete_real0_ready',passed=True))
assert run.state(b,(1,'parent'),(2,'child'),True,zero,0)=='WAIT';checks.append(dict(check='live_pids_never_terminal',passed=True))
assert run.state(b,(1,'parent'),None,False,None,59)=='WAIT';checks.append(dict(check='bounded_dead_child_live_parent_publication_grace',passed=True))
reject('grace_expired',lambda:run.state(b,(1,'parent'),None,False,None,61))
reject('driver_gone_without_complete_terminal',lambda:run.state(b,None,None,False,zero,0))
reject('failed_native',lambda:run.state(b,None,None,True,zero|dict(native_exit=-15,reason='RESOURCE_OR_TIME_LIMIT'),0))
reject('driver_pid_reused',lambda:run.state(b,(1,'other'),None,True,zero,0))
reject('native_pid_reused',lambda:run.state(b,(1,'parent'),(2,'other'),False,None,0))
l=dict(pid=2,identity=[2,'child'],argv=['frozen'],rss_cap=1<<30);e=zero|dict(pid=2,identity=[2,'child'],peak_sampled_rss=100)
run.receipt(l,e,b['native'],['frozen']);checks.append(dict(check='exact_native_ownwait0_identity_argv_cap',passed=True))
reject('wrong_argv',lambda:run.receipt(l|dict(argv=['changed']),e,b['native'],['frozen']))
reject('wrong_identity',lambda:run.receipt(l,e|dict(identity=[2,'changed']),b['native'],['frozen']))
reject('boolean_not_native_exit',lambda:run.receipt(l,e|dict(native_exit=False),b['native'],['frozen']))
with(H/'TEST_RESULT_FINAL.json').open('x')as f:json.dump(dict(status='PURE_BOUND_IDENTITY_TERMINAL_RACE_AND_RECEIPT_GUARDS_PASSED',checks=checks,qa_launches=0,producer_calls=0,factor_calls=0),f,indent=2)
print(json.dumps(dict(status='PASS',checks=len(checks),qa_launches=0)))
