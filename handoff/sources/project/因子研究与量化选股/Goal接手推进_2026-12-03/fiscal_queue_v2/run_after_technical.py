"""Wait for the exact technical owner, then resume the existing scheduler with79 versioned tasks."""
from pathlib import Path
import json,sys,os,time,subprocess,hashlib,sqlite3
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'scheduler_v2'))
from processes import process_identity,group_rss

def main():
    ready=json.loads((HERE/'READY.json').read_bytes());wait=json.loads((HERE/'WAIT_FOR.json').read_bytes())
    for name in ['config','registry']:
        p=Path(ready[name]['path']);raw=p.read_bytes();assert len(raw)==ready[name]['bytes'] and hashlib.sha256(raw).hexdigest()==ready[name]['sha256']
    (HERE/'WAITING.json').write_text(json.dumps(dict(pid=os.getpid(),identity=process_identity(os.getpid()),wait_for=wait,effects=False)))
    while True:
        identity=process_identity(wait['pid'])
        if identity is None:break
        assert identity==tuple(wait['identity']),'technical owner PID replaced';time.sleep(10)
    tech=HERE.parent/'tech265_51block_continuation';terminal=json.loads((tech/'TERMINAL.json').read_bytes())
    for f in tech.glob('*.launch.json'):
        launch=json.loads(f.read_bytes());assert process_identity(launch['worker_pid']) is None and launch['worker_pid'] not in group_rss(),'technical worker still live'
    preflight=json.loads((HERE/'ALL79_PREFLIGHT.json').read_bytes());assert preflight['status']=='ALL79_REAL_METADATA_PREFLIGHT_PASSED_NO_COMPUTATION' and len(preflight['results'])==79
    cmd=['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python','-B','-u',str(PIPE/'scheduler_v2/pipeline.py'),'--config',str(HERE/'config.json'),'--policy',str(HERE/'registry.json'),'resume']
    with (HERE/'scheduler.log').open('x') as log:
        child=subprocess.Popen(cmd,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
        (HERE/'NATIVE_LAUNCH.json').write_text(json.dumps(dict(pid=child.pid,identity=process_identity(child.pid),command=cmd,prior_technical_status=terminal['status'],effects=False),ensure_ascii=False,indent=2))
        code=child.wait()
    state=Path(ready['state'])
    with sqlite3.connect((state/'pipeline.sqlite3').as_uri()+'?mode=ro',uri=True) as db:
        states={k:s for k,s in db.execute('select id,state from tasks')}
    passed=all(states.get(k) in ['passed','reused'] for k in ready['changed79'])
    (HERE/'NATIVE_TERMINAL.json').write_text(json.dumps(dict(status='REMAINING79_PASSED_OLD_FAILURES_RETAINED' if passed else 'REMAINING79_INCOMPLETE',pid=child.pid,native_exit=code,source='OWN_SUBPROCESS_WAIT',states=states,new79_all_passed=passed,old_failures_not_converted_to_pass=True,effects=False),ensure_ascii=False,indent=2))
    print('native fiscal queue terminal',code,'new79 passed',passed,flush=True)

if __name__=='__main__':main()
