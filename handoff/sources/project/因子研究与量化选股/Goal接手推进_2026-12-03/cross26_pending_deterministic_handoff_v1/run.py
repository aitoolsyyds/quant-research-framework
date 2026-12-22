"""Exact-owner wait, then one original bounded check; never signals or posts."""
from pathlib import Path
import sys,json,time,os,fcntl
import bridge as b
H=b.H

def main(key):
 a,p,q=b.preflight(key);dest=H/'scopes'/key
 with(dest/'RUN.lock').open('a')as lease:
  fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
  b.save(dest/'STARTED.json',dict(pid=os.getpid(),identity=b.process().process_identity(os.getpid()),argv=sys.orig_argv,code_release=a.pin(H/'CODE_RELEASE.json'),plan=a.pin(dest/'PLAN.json'),source='ACTUAL_DETACHED_HANDOFF_NOT_ROOT_ADOPTION'))
  gone_since=None
  try:
   while True:
    state=b.owners(key,p,q,a);action=b.decision(state)
    with(dest/'OBSERVATIONS.jsonl').open('a')as f:f.write(json.dumps(dict(at=time.time(),action=action,state=state))+'\n')
    assert(dest/'OBSERVATIONS.jsonl').stat().st_size<16<<20,'OBSERVER_LOG_CAP_NO_NEW_CHECK'
    if action=='SOURCE_FAILED':raise ValueError('SOURCE_CONTINUATION_FAILED_PRESERVE')
    if action=='SOURCE_GONE_UNCLOSED':
     if gone_since is None:gone_since=time.monotonic()
     if time.monotonic()-gone_since>60:raise ValueError('SOURCE_GONE_UNCLOSED_EXIT_UNKNOWN_AFTER60S_NO_CHECK')
    else:gone_since=None
    if action=='READY':break
    time.sleep(15)
   made=b.admission(key);b.save(dest/'CHECK_ADMISSION.json',made);b.phase(key);task=a.NATIVE_TASK;e=a.doc(a.pin(dest/'native'/task/'check.exit.json'));l=a.doc(a.pin(dest/'native'/task/'check.launch.json'));result=a.doc(a.pin(dest/'RESULT.json'));full=a.doc(result['full_check'])
   assert e['source']=='OWN_SUBPROCESS_WAIT'and type(e['native_exit'])is int and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==result['pid']and e['identity']==l['identity']and l['rss_cap']==1<<30 and full['independent_samples']==312 and full['differences']==0
   b.save(dest/'TERMINAL.json',dict(status='DETERMINISTIC_FULL_SCOPE_CHECK0_WAIT_ROOT_NO_POST',result=a.pin(dest/'RESULT.json'),check_exit=a.pin(dest/'native'/task/'check.exit.json'),check_launch=a.pin(dest/'native'/task/'check.launch.json'),mode=result['mode'],old_collector_exit=None if result['old_collector']is None else result['old_collector']['native_exit'],orphan_compute_exit=None,factor_compute_calls=0,formal_posted=False))
  except BaseException as exc:
   b.save(dest/'FAILED.json',dict(status='HANDOFF_FAILED_OR_INTERRUPTED_PRESERVE_NO_AUTO_RETRY',error=repr(exc),factor_compute_calls=0,formal_posted=False));raise
if __name__=='__main__':
 assert len(sys.argv)==3 and sys.argv[1]in ['preflight','run']and sys.argv[2]in b.SPECS
 if sys.argv[1]=='preflight':
  a,p,q=b.preflight(sys.argv[2]);print(json.dumps(dict(key=sys.argv[2],state=b.owners(sys.argv[2],p,q,a),keys=q['keys'],native_started=False)))
 else:main(sys.argv[2])
