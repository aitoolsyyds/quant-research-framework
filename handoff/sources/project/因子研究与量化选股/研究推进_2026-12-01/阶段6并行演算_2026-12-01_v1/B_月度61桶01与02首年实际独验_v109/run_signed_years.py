"""Run only the two signed single-year readsets from the B109 index."""
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time

def require(ok,reason):
    if not ok:
        raise ValueError(reason)

def main():
    index,adapter,home=map(Path,sys.argv[1:4])
    index_hash=sys.argv[4]
    raw=index.read_bytes()
    require(len(raw)==681 and sha256(raw).hexdigest()==index_hash,'EXACT_ROOT_INDEX')
    obj=json.loads(raw)
    require(obj['parallel_comparators']==1 and obj['efficacy'] is False
            and (obj['keys'],obj['samples'])==(61183,2928),'EXACT_ROOT_COMPARISON_SCOPE')
    plan=[]
    for number,p in zip((1,2),obj['readsets'],strict=True):
        ref=Path(p['path'])
        data=ref.read_bytes()
        require(ref.parent==index.parent and ref.resolve()==ref and
                (len(data),sha256(data).hexdigest())==(p['bytes'],p['sha256']),'EXACT_SIGNED_YEAR_PIN')
        x=json.loads(data)
        year,=x['years']
        require(x['status']=='B108_EXACT_ANNUAL_RESULT_READ_RELEASED' and x['efficacy'] is False
                and x['bucket']==year['bucket']==number and year['year']==2010
                and year['job_id']==f'{number:02}_2010','EXACT_SIGNED_YEAR_SCOPE')
        output=adapter.parent/f'run_{number:02}_2010_{p["sha256"][:12]}'
        require(not output.exists(),'PRESERVE_EXISTING_ATTEMPT')
        plan.append((number,ref,p['sha256'],output))
    print(json.dumps(dict(wrapper_pid=os.getpid(),parallel=1,input_index_sha256=index_hash)),flush=True)
    start=time.monotonic()
    statuses=[]
    with (home/'native_journal.ndjson').open('x',encoding='utf-8') as journal:
        for bucket,p,hs,out in plan:
            log=home/f'bucket_{bucket:02}_2010.log'
            command=[sys.executable,'-B',str(adapter),'--compare',str(p),hs]
            at=time.monotonic()
            with log.open('xb') as f:
                job=subprocess.Popen(command,stdout=f,stderr=subprocess.STDOUT)
                detail=dict(bucket=bucket,year=2010,pid=job.pid,command=command,log=str(log),out=str(out),readset_sha256=hs)
                st=detail|{'event':'STARTED'}
                print(json.dumps(st,ensure_ascii=False),flush=True)
                journal.write(json.dumps(st,ensure_ascii=False)+'\n')
                journal.flush()
                code=job.wait()
            end=detail|dict(event='EXITED',exit_code=code,wall_seconds=time.monotonic()-at)
            print(json.dumps(end,ensure_ascii=False),flush=True)
            journal.write(json.dumps(end,ensure_ascii=False)+'\n')
            journal.flush()
            statuses.append(end)
            if code:
                print(log.read_text(encoding='utf-8')[-4500:],flush=True)
    exit_code=int(any(x['exit_code'] for x in statuses))
    with (home/'native_terminal.json').open('x',encoding='utf-8') as f:
        json.dump(dict(wrapper_pid=os.getpid(),exit_code=exit_code,elapsed_seconds=time.monotonic()-start,
             parallel=1,index_sha256=index_hash,runs=statuses),f,ensure_ascii=False,indent=2)
        f.write('\n')
    return exit_code

if __name__=='__main__':
    raise SystemExit(main())

