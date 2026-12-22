"""Once-only symbols sample and read-only task identity check for the pilot."""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
PIPELINE = HERE.parent
STATE = PIPELINE/'runtime/state'
TASK = 'fiscal162.201104.201105'
ATTEMPT = STATE/f'attempts/{TASK}/compute-001'
COMMAND = ['/usr/bin/sample','25858','3','10','-file',str(HERE/'adapter_symbols.sample.txt')]
CODE = PIPELINE/'scheduler_v2/processes.py'
MARKER = HERE/'sample_started.json'


def exclusive(path, record):
    with path.open('x') as file:
        json.dump(record,file,ensure_ascii=False,indent=2,sort_keys=True)
        file.write('\n')


def identity():
    # All database data access is a single read-only claim lookup.
    with sqlite3.connect((STATE/'pipeline.sqlite3').as_uri()+'?mode=ro',uri=True,timeout=2) as db:
        db.execute('PRAGMA query_only=ON')
        db.row_factory = sqlite3.Row
        claim = dict(db.execute("""SELECT id,state,phase,pid,pgid,start_identity,compute_attempts,
                      claim_token,claim_argv_sha256 FROM tasks WHERE id=?""",(TASK,)).fetchone())
    worker = json.loads((ATTEMPT/'worker_launched.json').read_bytes())
    adapter = json.loads((ATTEMPT/'adapter_launched.json').read_bytes())
    protocol = ('pid','pgid','start_identity','claim_token')
    argv = claim.pop('claim_argv_sha256')
    assert claim['state']=='running' and claim['phase']=='compute' and claim['compute_attempts']==1
    assert all(claim[k]==worker[k]==adapter[k] for k in protocol)
    assert argv==worker['argv_sha256']==adapter['argv_sha256']
    assert adapter['adapter_pid']==25858 and worker['pgid']==25857
    assert processes.process_identity(worker['pid'])==(worker['pgid'],worker['start_identity'])
    assert processes.process_identity(adapter['adapter_pid'])==(worker['pgid'],adapter['adapter_start_identity'])
    proc = subprocess.check_output(['/bin/ps','-p','25858','-o',
                          'pid=,ppid=,pgid=,lstart=,etime=,time=,%cpu=,rss=,state=,command='],text=True).strip()
    assert proc.split()[:3]==['25858','25857','25857'] and 'entry.py compute '+TASK+' ' in proc
    claim['claim_token_sha256']=sha256(claim.pop('claim_token').encode()).hexdigest()
    return dict(state=claim, argv_sha256=argv, adapter_pid=25858,
                adapter_start_identity=adapter['adapter_start_identity'], ps=proc)


if __name__ == '__main__':
    assert not MARKER.exists(), 'one sampling attempt only'
    manifest = json.loads((PIPELINE/'scheduler_v2/delivery_manifest.json').read_bytes())
    def pins(obj):
        if isinstance(obj, dict):
            if obj.get('path')==str(CODE) and 'sha256' in obj:
                yield obj
            for value in obj.values():
                yield from pins(value)
        elif isinstance(obj,list):
            for value in obj:
                yield from pins(value)
    ref = next(pins(manifest))
    assert sha256(CODE.read_bytes()).hexdigest()==ref['sha256']
    sys.path.insert(0,str(CODE.parent))
    import processes
    before = identity()
    exclusive(MARKER,dict(before=before, command=COMMAND,
                           started_at=datetime.now(timezone.utc).isoformat(), identity_code=ref))
    t = time.monotonic()
    proc = subprocess.run(COMMAND,capture_output=True,text=True,timeout=12)
    try:
        after = identity()
    except (AssertionError, TypeError, OSError, sqlite3.Error) as error:
        after = {'identity_verification':type(error).__name__+': '+str(error)}
    evidence = dict(command=COMMAND,before=before,after=after,native_exit=proc.returncode,
                    elapsed_seconds=time.monotonic()-t, stdout=proc.stdout,stderr=proc.stderr,
                    tool_process='macOS sample; all symbols only', effects=False)
    exclusive(HERE/'sample_execution.json',evidence)
    print(json.dumps({k:evidence[k] for k in ('native_exit','elapsed_seconds','stderr')},ensure_ascii=False))
