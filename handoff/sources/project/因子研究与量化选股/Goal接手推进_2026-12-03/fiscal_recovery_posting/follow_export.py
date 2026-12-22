"""Follow this one native queue; export only when a new registered pair passes."""
from pathlib import Path
import json,sqlite3,time,os,sys,fcntl
import posting
HOME=Path(__file__).resolve().parent
HERE=HOME.parent/"fiscal_queue_v2"
PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'scheduler_v2'))
from processes import process_identity

def main():
    ready=json.loads((HERE/'READY.json').read_bytes());native=json.loads((HERE/'NATIVE_LAUNCH.json').read_bytes());ids=set(ready['changed79']);dbpath=Path(ready['state'])/'pipeline.sqlite3'
    seen=set();failures=0
    with (HERE/'export_follower.lock').open('a') as lease:
        fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB)
        (HOME/'EXPORT_FOLLOW_STARTED.json').write_text(json.dumps(dict(pid=os.getpid(),identity=process_identity(os.getpid()),native=native,job_scope=79,effects=False),ensure_ascii=False,indent=2))
        while True:
            with sqlite3.connect(dbpath.as_uri()+'?mode=ro',uri=True) as db:states=dict(db.execute('select id,state from tasks'))
            passed={k for k in ids if states.get(k)=='passed'}
            owner=process_identity(native['pid'])
            assert owner is None or owner==tuple(native['identity']),'native PID reused'
            if passed-seen:
                try:
                    result=posting.export_for_controller();seen=passed;failures=0
                    with (HOME/'EXPORT_FOLLOW_EVENTS.jsonl').open('a') as f:f.write(json.dumps(result,ensure_ascii=False)+'\n')
                except Exception as e:
                    failures+=1;(HOME/'EXPORT_FOLLOW_ISSUE.json').write_text(json.dumps(dict(error=repr(e),attempts=failures,compute_not_stopped=True),ensure_ascii=False))
                    if failures>=3:raise
            if owner is None:
                (HOME/'EXPORT_FOLLOW_TERMINAL.json').write_text(json.dumps(dict(status='QUEUE_TERMINAL_FOLLOW_FINISHED',passed=sorted(passed),unpassed={k:states.get(k) for k in ids-passed},effects=False),ensure_ascii=False,indent=2));return
            time.sleep(30)

if __name__=='__main__':main()
